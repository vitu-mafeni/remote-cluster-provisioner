package controller

import (
	"context"
	"errors"
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/pkg/safety"
)

// annotationProvisionedSafetyMode records the safety mode a node was provisioned
// with, the way annotationProvisionedVPNMode records the VPN mode: a later edit
// of spec.safety.mode must not change how an already touched host is provisioned
// further or cleaned up (the Standard teardown would purge packages and wipe
// directories a PreserveExisting host depends on).
const annotationProvisionedSafetyMode = "infra.dcn.ssu.ac.kr/provisioned-safety-mode"

// applyRecordedSafetyMode makes c.Spec.Safety.Mode the recorded mode, if any. c
// must be a copy that is never written back to the API server.
func applyRecordedSafetyMode(c *infrav1.RemoteCluster) {
	mode := c.Annotations[annotationProvisionedSafetyMode]
	if mode == "" {
		return
	}
	if c.Spec.Safety == nil {
		c.Spec.Safety = &infrav1.SafetyConfig{}
	}
	c.Spec.Safety.Mode = mode
}

// effectiveSafetyEnabled reports whether PreserveExisting applies to c: the
// recorded mode wins, the spec is used while nothing has been provisioned.
func effectiveSafetyEnabled(c *infrav1.RemoteCluster) bool {
	cp := c.DeepCopy()
	applyRecordedSafetyMode(cp)
	return safety.Enabled(cp)
}

// recordProvisionedSafetyMode stores the safety mode in use, once, just before
// the host is modified.
func (r *RemoteClusterReconciler) recordProvisionedSafetyMode(ctx context.Context, cluster *infrav1.RemoteCluster) error {
	if cluster.Annotations[annotationProvisionedSafetyMode] != "" {
		return nil
	}
	mode := safety.ModeStandard
	if safety.Enabled(cluster) {
		mode = safety.ModePreserveExisting
	}
	if err := r.patchAnnotation(ctx, cluster, annotationProvisionedSafetyMode, mode); err != nil {
		return fmt.Errorf("recording provisioned safety mode: %w", err)
	}
	ensureAnnotations(cluster)[annotationProvisionedSafetyMode] = mode
	return nil
}

// releaseSafetyModeIfUntouched removes the recorded mode when provisioning
// failed before any phase completed (a preflight block, for example), so the
// spec can still be corrected. Best effort.
func (r *RemoteClusterReconciler) releaseSafetyModeIfUntouched(ctx context.Context, cluster *infrav1.RemoteCluster) {
	fresh := &infrav1.RemoteCluster{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(cluster), fresh); err != nil {
		return
	}
	if _, ok := fresh.Annotations[annotationProvisionedSafetyMode]; !ok || !r.provisioningUntouched(fresh) {
		return
	}
	patch := client.MergeFrom(fresh.DeepCopy())
	delete(fresh.Annotations, annotationProvisionedSafetyMode)
	if err := r.Patch(ctx, fresh, patch); err != nil {
		logf.FromContext(ctx).Error(err, "failed to release the recorded safety mode (non-fatal)")
	}
}

// failProvisioning records a provisioning failure. The errors of the
// PreserveExisting guards are not ordinary failures: nothing is retried against
// them with the normal budget, because retrying cannot help and the host is
// intact (blocked, refused) or must be looked at by a human (drift).
func (r *RemoteClusterReconciler) failProvisioning(ctx context.Context, cluster *infrav1.RemoteCluster, reason string, err error) (ctrl.Result, error) {
	r.releaseSafetyModeIfUntouched(ctx, cluster)

	var blocked *safety.BlockedError
	var refused *safety.RefusedError
	var drift *safety.DriftError
	switch {
	case errors.As(err, &blocked):
		return r.failNoCount(ctx, cluster, "SafetyBlocked", err)
	case errors.As(err, &refused):
		return r.failNoCount(ctx, cluster, "SafetyRefused", err)
	case errors.As(err, &drift):
		if perr := r.patchAnnotation(ctx, cluster, safety.AnnotationHalt, truncateMessage(err.Error())); perr != nil {
			logf.FromContext(ctx).Error(perr, "failed to record the safety halt (non-fatal)")
		}
		return r.failNoCount(ctx, cluster, "EnvironmentDrift", err)
	}
	return r.fail(ctx, cluster, reason, err)
}

// safetyHalted stops provisioning while the halt annotation is present.
func (r *RemoteClusterReconciler) safetyHalted(ctx context.Context, cluster *infrav1.RemoteCluster) (ctrl.Result, bool) {
	halt, ok := cluster.Annotations[safety.AnnotationHalt]
	if !ok {
		return ctrl.Result{}, false
	}
	res, _ := r.failNoCount(ctx, cluster, "SafetyHalt", fmt.Errorf(
		"provisioning is halted because the PreserveExisting drift guard fired (%s); investigate the host, then remove the annotation %s to continue",
		halt, safety.AnnotationHalt))
	return res, true
}

// skippedPackageVariants lists the PackageVariants that are not created for c.
func skippedPackageVariants(c *infrav1.RemoteCluster) []string {
	if !effectiveSafetyEnabled(c) {
		return nil
	}
	out := append([]string{}, safety.SkippedPackageVariants...)
	if c.Spec.Safety != nil {
		out = append(out, c.Spec.Safety.SkipPackageVariants...)
	}
	return out
}

// withoutPackageVariants drops the variants whose name is in skip.
func withoutPackageVariants(in []packageVariantSpec, skip []string) []packageVariantSpec {
	if len(skip) == 0 {
		return in
	}
	drop := make(map[string]bool, len(skip))
	for _, n := range skip {
		drop[n] = true
	}
	out := make([]packageVariantSpec, 0, len(in))
	for _, v := range in {
		if !drop[v.name] {
			out = append(out, v)
		}
	}
	return out
}

// withSafeGPUOperator adds the host-preserving values function to the GPU Operator variant in PreserveExisting
// mode: the chart's default driver, container toolkit, device plugin and MIG manager would otherwise reach into
// a host that has its own driver, NVIDIA container runtimes and running GPU workloads.
func withSafeGPUOperator(c *infrav1.RemoteCluster, in []packageVariantSpec) []packageVariantSpec {
	if !effectiveSafetyEnabled(c) {
		return in
	}
	out := make([]packageVariantSpec, len(in))
	copy(out, in)
	for i := range out {
		if out[i].name != safety.GPUOperatorVariant && out[i].name != safety.GPUOperatorVariant+"-"+c.Spec.ClusterName {
			continue
		}
		out[i].mutators = append(append([]interface{}{}, out[i].mutators...), map[string]interface{}{
			"image": safety.GPUOperatorMutatorImage,
			"configMap": map[string]interface{}{
				"name":   "preserve-existing-gpu-operator",
				"source": safety.GPUOperatorSafeValuesSource,
			},
		})
	}
	return out
}

// withSafeVGPUPlugin limits the Volcano vGPU device plugin to the GPUs of spec.safety.gpuAllowList in PreserveExisting
// mode, so that the later, deliberate gpu=on label exposes the allow-listed GPUs only and not every GPU of the host.
func withSafeVGPUPlugin(c *infrav1.RemoteCluster, in []packageVariantSpec) []packageVariantSpec {
	if !effectiveSafetyEnabled(c) {
		return in
	}
	cp := c.DeepCopy()
	applyRecordedSafetyMode(cp)
	if cp.Spec.Safety == nil || len(cp.Spec.Safety.GPUAllowList) == 0 {
		return in
	}
	out := make([]packageVariantSpec, len(in))
	copy(out, in)
	for i := range out {
		if out[i].name != safety.VGPUPluginVariant && out[i].name != safety.VGPUPluginVariant+"-"+c.Spec.ClusterName {
			continue
		}
		out[i].mutators = append(append([]interface{}{}, out[i].mutators...), map[string]interface{}{
			"image": safety.GPUOperatorMutatorImage,
			"configMap": map[string]interface{}{
				"name":   "preserve-existing-vgpu-allowlist",
				"source": safety.VGPUPluginAllowListSource(cp.Spec.Safety.GPUAllowList),
			},
		})
	}
	return out
}
