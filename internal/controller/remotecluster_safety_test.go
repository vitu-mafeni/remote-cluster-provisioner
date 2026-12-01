package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/pkg/safety"
)

func safeNode(name string) *infrav1.RemoteCluster {
	n := node(name, "one-box", "control-plane")
	n.Spec.Safety = &infrav1.SafetyConfig{Mode: safety.ModePreserveExisting}
	return n
}

func TestFailProvisioning_SafetyErrorsDoNotConsumeTheRetryBudget(t *testing.T) {
	ctx := context.Background()
	blocked := &safety.BlockedError{Findings: []safety.Finding{{Code: "existing-kubernetes", Severity: safety.SeverityBlock, Message: "k3s is running"}}}
	refused := &safety.RefusedError{Phase: "CRI-O Install", Detail: "SAFETY-COLLISION: /usr/bin/runc"}
	drift := &safety.DriftError{Phase: "CRI-O Install", Detail: "UNIT docker.service changed"}

	for _, tc := range []struct {
		name       string
		err        error
		wantReason string
		wantHalt   bool
	}{
		{"blocked", fmt.Errorf("initializing control plane: %w", blocked), "SafetyBlocked", false},
		{"refused", fmt.Errorf("initializing control plane: %w", refused), "SafetyRefused", false},
		{"drift", fmt.Errorf("initializing control plane: %w", drift), "EnvironmentDrift", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestReconciler(t, safeNode("n"))
			cluster := getRC(t, r, "n")
			if _, err := r.failProvisioning(ctx, cluster, "ControlPlaneInitFailed", tc.err); err != nil {
				t.Fatal(err)
			}
			got := getRC(t, r, "n")
			if got.Status.ProvisionRetryCount != 0 {
				t.Errorf("a PreserveExisting guard must not consume the retry budget, count = %d", got.Status.ProvisionRetryCount)
			}
			if got.Status.Phase != phaseFailed || !strings.Contains(got.Status.Message, tc.err.Error()[:20]) {
				t.Errorf("status = %q / %q", got.Status.Phase, got.Status.Message)
			}
			if _, halted := got.Annotations[safety.AnnotationHalt]; halted != tc.wantHalt {
				t.Errorf("halt annotation present = %v, want %v", halted, tc.wantHalt)
			}
		})
	}

	// An ordinary failure still uses the budget.
	r := newTestReconciler(t, safeNode("n"))
	if _, err := r.failProvisioning(ctx, getRC(t, r, "n"), "ControlPlaneInitFailed", errors.New("ssh timeout")); err != nil {
		t.Fatal(err)
	}
	if got := getRC(t, r, "n"); got.Status.ProvisionRetryCount != 1 {
		t.Errorf("an ordinary failure must count, got %d", got.Status.ProvisionRetryCount)
	}
}

func TestSafetyHaltBlocksProvisioningUntilRemoved(t *testing.T) {
	ctx := context.Background()
	n := safeNode("n")
	n.Annotations = map[string]string{safety.AnnotationHalt: "UNIT docker.service changed"}
	r := newTestReconciler(t, n)

	if _, halted := r.safetyHalted(ctx, getRC(t, r, "n")); !halted {
		t.Fatal("the halt annotation must stop provisioning")
	}
	got := getRC(t, r, "n")
	if !strings.Contains(got.Status.Message, safety.AnnotationHalt) || !strings.Contains(got.Status.Message, "docker.service") {
		t.Errorf("the status must tell what to do: %q", got.Status.Message)
	}

	delete(got.Annotations, safety.AnnotationHalt)
	if _, halted := r.safetyHalted(ctx, got); halted {
		t.Error("provisioning must continue once the annotation is removed")
	}
}

func TestProvisionedSafetyModeSticksAndIsReleasedWhenUntouched(t *testing.T) {
	ctx := context.Background()
	r := newTestReconciler(t, safeNode("n"))
	cluster := getRC(t, r, "n")

	if err := r.recordProvisionedSafetyMode(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	if got := getRC(t, r, "n").Annotations[annotationProvisionedSafetyMode]; got != safety.ModePreserveExisting {
		t.Fatalf("recorded mode = %q", got)
	}

	// Editing the spec afterwards must not turn the guard off for a recorded host.
	edited := getRC(t, r, "n")
	edited.Spec.Safety.Mode = safety.ModeStandard
	if !effectiveSafetyEnabled(edited) {
		t.Error("a recorded PreserveExisting host must stay PreserveExisting after the spec is edited")
	}
	cp := withEffectiveVPNMode(edited)
	if !safety.Enabled(cp) {
		t.Error("the copy handed to pkg/kubeadm must carry the recorded mode")
	}
	if edited.Spec.Safety.Mode != safety.ModeStandard {
		t.Error("the object itself must not be modified")
	}

	// A failure before any phase completed releases the record so the spec can be fixed.
	r.releaseSafetyModeIfUntouched(ctx, getRC(t, r, "n"))
	if _, ok := getRC(t, r, "n").Annotations[annotationProvisionedSafetyMode]; ok {
		t.Error("the mode must be released when nothing was provisioned")
	}

	// ...but not once a phase has completed.
	if err := r.recordProvisionedSafetyMode(ctx, getRC(t, r, "n")); err != nil {
		t.Fatal(err)
	}
	if err := r.patchAnnotation(ctx, getRC(t, r, "n"), annotationLastCompletedPhaseCP, "2"); err != nil {
		t.Fatal(err)
	}
	r.releaseSafetyModeIfUntouched(ctx, getRC(t, r, "n"))
	if _, ok := getRC(t, r, "n").Annotations[annotationProvisionedSafetyMode]; !ok {
		t.Error("the mode must stay recorded once a phase completed")
	}
}

func TestStandardClusterIsUnaffected(t *testing.T) {
	n := node("n", "c", "control-plane")
	if effectiveSafetyEnabled(n) || len(skippedPackageVariants(n)) != 0 {
		t.Error("a cluster without spec.safety must behave exactly as before")
	}
	n.Spec.Safety = &infrav1.SafetyConfig{Mode: safety.ModeStandard, SkipPackageVariants: []string{"harbor-variant"}}
	if effectiveSafetyEnabled(n) || len(skippedPackageVariants(n)) != 0 {
		t.Error("Standard mode must not skip any PackageVariant")
	}
}

func TestPreserveExistingSkipsOnlyTheListedVariants(t *testing.T) {
	n := safeNode("n")
	n.Spec.Safety.SkipPackageVariants = []string{"harbor-variant"}
	skip := skippedPackageVariants(n)

	in := []packageVariantSpec{{name: "keycloak-variant"}, {name: "gpu-operator-variant"}, {name: "harbor-variant"}, {name: "volcano-variant"}}
	var kept []string
	for _, v := range withoutPackageVariants(in, skip) {
		kept = append(kept, v.name)
	}
	if strings.Join(kept, ",") != "keycloak-variant,gpu-operator-variant,volcano-variant" {
		t.Errorf("kept %v: only the listed variants may be dropped; the GPU operator is deployed", kept)
	}
	if len(withoutPackageVariants(in, nil)) != len(in) {
		t.Error("an empty skip list must keep everything")
	}
}

// TestPreserveExistingGPUOperatorGetsTheSafeValuesFunction: the GPU Operator is deployed in PreserveExisting
// mode, with a starlark mutator that forces driver, toolkit, device plugin, MIG manager and DCGM off; every
// other variant and Standard mode are untouched.
func TestPreserveExistingGPUOperatorGetsTheSafeValuesFunction(t *testing.T) {
	node := safeNode("n")
	node.Spec.ClusterName = "hallym-dgx"
	in := []packageVariantSpec{{name: "keycloak-variant"}, {name: "gpu-operator-variant-hallym-dgx", mutators: []interface{}{"existing"}}}

	out := withSafeGPUOperator(node, in)
	if len(out[0].mutators) != 0 {
		t.Error("only the GPU operator variant may get the function")
	}
	if len(out[1].mutators) != 2 || out[1].mutators[0] != "existing" {
		t.Fatalf("the function must be appended after the variant's own mutators: %v", out[1].mutators)
	}
	m, ok := out[1].mutators[1].(map[string]interface{})
	if !ok || m["image"] != safety.GPUOperatorMutatorImage {
		t.Fatalf("unexpected mutator: %v", out[1].mutators[1])
	}
	src := m["configMap"].(map[string]interface{})["source"].(string)
	for _, want := range []string{`"driver"`, `"toolkit"`, `"devicePlugin"`, `"migManager"`, `"dcgm"`, `comp["enabled"] = False`, `"gpu-operator"`, `["runtimeClass"] = "nvidia-legacy"`} {
		if !strings.Contains(src, want) {
			t.Errorf("the starlark source must contain %s:\n%s", want, src)
		}
	}
	if len(in[1].mutators) != 1 {
		t.Error("the input must not be modified")
	}

	std := safeNode("n")
	std.Spec.ClusterName = "hallym-dgx"
	std.Spec.Safety = &infrav1.SafetyConfig{Mode: safety.ModeStandard}
	if got := withSafeGPUOperator(std, in); len(got[1].mutators) != 1 {
		t.Error("Standard mode must leave the GPU operator variant alone")
	}
}

// TestPreserveExistingVGPUPluginIsLimitedToTheAllowList: gpu=on must expose the allow-listed GPUs only.
func TestPreserveExistingVGPUPluginIsLimitedToTheAllowList(t *testing.T) {
	const gpu = "GPU-0c8e5309-4b52-2265-d5b9-e25a88c326f6"
	n := safeNode("n")
	n.Spec.ClusterName = "hallym-dgx"
	n.Spec.Safety.GPUAllowList = []string{gpu}
	in := []packageVariantSpec{{name: "volcano-variant"}, {name: "volcano-vgpu-device-plugin-variant-hallym-dgx"}}

	out := withSafeVGPUPlugin(n, in)
	if len(out[0].mutators) != 0 {
		t.Error("only the vGPU plugin variant may get the function")
	}
	if len(out[1].mutators) != 1 {
		t.Fatalf("the vGPU plugin variant must get the function: %v", out[1].mutators)
	}
	m := out[1].mutators[0].(map[string]interface{})
	if m["image"] != safety.GPUOperatorMutatorImage {
		t.Errorf("unexpected image %v", m["image"])
	}
	src := m["configMap"].(map[string]interface{})["source"].(string)
	for _, want := range []string{gpu, "NVIDIA_VISIBLE_DEVICES", `"volcano-vgpu-device-plugin"`, "volcano-device-plugin", "name: monitor", "postRenderers", "privileged: false"} {
		if !strings.Contains(src, want) {
			t.Errorf("the starlark source must contain %q:\n%s", want, src)
		}
	}
	if len(in[1].mutators) != 0 {
		t.Error("the input must not be modified")
	}

	// several GPUs are comma separated
	n.Spec.Safety.GPUAllowList = []string{gpu, "GPU-8214374f-8790-ef02-78e4-ecb839d2428a"}
	two := withSafeVGPUPlugin(n, in)[1].mutators[0].(map[string]interface{})["configMap"].(map[string]interface{})["source"].(string)
	if !strings.Contains(two, gpu+",GPU-8214374f-8790-ef02-78e4-ecb839d2428a") {
		t.Errorf("the allow-list must be comma separated:\n%s", two)
	}

	std := safeNode("n")
	std.Spec.ClusterName = "hallym-dgx"
	std.Spec.Safety = &infrav1.SafetyConfig{Mode: safety.ModeStandard, GPUAllowList: []string{gpu}}
	if got := withSafeVGPUPlugin(std, in); len(got[1].mutators) != 0 {
		t.Error("Standard mode must leave the vGPU plugin alone")
	}
	noList := safeNode("n")
	if got := withSafeVGPUPlugin(noList, in); len(got[1].mutators) != 0 {
		t.Error("without an allow-list (a CPU node) there is nothing to restrict")
	}
}
