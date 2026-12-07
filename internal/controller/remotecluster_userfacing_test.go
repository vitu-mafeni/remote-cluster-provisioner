package controller

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func legacyPV(name string, labels map[string]string, downstreamRepo string) *unstructured.Unstructured {
	pv := unstr("config.porch.kpt.dev/v1alpha1", "PackageVariant", packageVariantNamespace, name, labels)
	pv.Object["spec"] = map[string]interface{}{
		"downstream": map[string]interface{}{"package": "ml-system", "repo": downstreamRepo},
	}
	return pv
}

func countPVs(t *testing.T, r *RemoteClusterReconciler) int {
	t.Helper()
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: packageVariantGVK.Group, Version: packageVariantGVK.Version, Kind: "PackageVariantList"})
	if err := r.List(context.Background(), list); err != nil {
		t.Fatal(err)
	}
	return len(list.Items)
}

// Clusters created before variant names carried the cluster name own
// "ml-system-variant"; the controller must keep updating that object instead of
// creating "ml-system-variant-<cluster>" next to it for the same downstream package.
func TestUpsertPackageVariants_ReusesPreUniqueNameOfThisCluster(t *testing.T) {
	for _, tc := range []struct {
		name     string
		existing *unstructured.Unstructured
		want     string // name that must carry the update
	}{
		{"labelled for this cluster", legacyPV("ml-system-variant", map[string]string{remoteClusterLabelKey: "c1"}, "c1"), "ml-system-variant"},
		{"unlabelled, downstream is this cluster's repo", legacyPV("ml-system-variant", nil, "c1"), "ml-system-variant"},
		{"labelled for another cluster", legacyPV("ml-system-variant", map[string]string{remoteClusterLabelKey: "c2"}, "c2"), "ml-system-variant-c1"},
		{"unlabelled, another cluster's repo", legacyPV("ml-system-variant", nil, "c2"), "ml-system-variant-c1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestReconciler(t, tc.existing)
			cp := node("cp", "c1", "control-plane")
			spec := []packageVariantSpec{{name: "ml-system-variant-c1", upstream: packageRef{pkg: "ml-platform/ml-system", repo: "platform", revision: "v2"}}}
			if err := r.upsertPackageVariants(context.Background(), cp, spec); err != nil {
				t.Fatal(err)
			}
			got, ok := getPV(t, r, tc.want)
			if !ok {
				t.Fatalf("expected the update on %q", tc.want)
			}
			if rev, _, _ := unstructured.NestedString(got.Object, "spec", "upstream", "revision"); rev != "v2" {
				t.Errorf("%s not updated: revision %q", tc.want, rev)
			}
			wantCount := 2
			if tc.want == "ml-system-variant" {
				wantCount = 1
			}
			if n := countPVs(t, r); n != wantCount {
				t.Errorf("PackageVariants = %d, want %d", n, wantCount)
			}
		})
	}
}

// Once the per-cluster object exists it stays the one that is updated.
func TestUpsertPackageVariants_PrefersExistingPerClusterName(t *testing.T) {
	r := newTestReconciler(t,
		legacyPV("ml-system-variant", map[string]string{remoteClusterLabelKey: "c1"}, "c1"),
		legacyPV("ml-system-variant-c1", map[string]string{remoteClusterLabelKey: "c1"}, "c1"))
	spec := []packageVariantSpec{{name: "ml-system-variant-c1", upstream: packageRef{pkg: "p", repo: "r", revision: "v3"}}}
	if err := r.upsertPackageVariants(context.Background(), node("cp", "c1", "control-plane"), spec); err != nil {
		t.Fatal(err)
	}
	got, _ := getPV(t, r, "ml-system-variant-c1")
	if rev, _, _ := unstructured.NestedString(got.Object, "spec", "upstream", "revision"); rev != "v3" {
		t.Errorf("per-cluster variant not updated: revision %q", rev)
	}
	old, _ := getPV(t, r, "ml-system-variant")
	if rev, _, _ := unstructured.NestedString(old.Object, "spec", "upstream", "revision"); rev != "" {
		t.Errorf("the old-name variant must be left alone once the per-cluster one exists, got revision %q", rev)
	}
}

// Provisioning installs the edge proxy in Post-Init; recording the address keeps
// the first Ready reconcile from running the whole Nginx install again.
func TestReconcileControlPlane_RecordsNginxAddressInstalledDuringProvisioning(t *testing.T) {
	for _, tc := range []struct {
		name, installed string
	}{
		{"proxy installed", "203.0.113.10"},
		{"no proxy", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := node("cp", "c1", "control-plane")
			cp.Spec.UserFacingIP = "203.0.113.10"
			r := newTestReconciler(t, cp)
			r.controlPlaneJobs.Store("default/cp", cpJobWithResult(cp, controlPlaneJobResult{
				joinCommand:       "kubeadm join 10.0.0.5:6443 --token abcdef.0123456789abcdef --discovery-token-ca-cert-hash sha256:00",
				nginxUserFacingIP: tc.installed,
			}))
			_, _ = r.reconcileControlPlane(context.Background(), getRC(t, r, "cp")) // later post-init steps may fail without Porch

			got, ok := getRC(t, r, "cp").Annotations[annotationNginxUserFacingIP]
			if tc.installed == "" {
				if ok {
					t.Errorf("no proxy was installed, but %q was recorded", got)
				}
				return
			}
			if got != tc.installed {
				t.Errorf("recorded Nginx address = %q, want %q", got, tc.installed)
			}
		})
	}
}
