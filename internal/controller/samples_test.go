package controller

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/pkg/safety"
)

// The samples that docs/hallym-install.md and the user guide tell people to apply must keep matching the API: a renamed or
// removed field would otherwise be dropped silently by the API server (a RemoteCluster that loses spec.safety is provisioned in
// Standard mode, which is destructive on a shared host).
func TestPreserveExistingSamplesMatchTheAPI(t *testing.T) {
	for _, name := range []string{"hallym_remotecluster.yaml", "infra_v1_remotecluster_preserve_existing.yaml"} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "..", "config", "samples", name))
			if err != nil {
				t.Fatal(err)
			}
			var found bool
			for _, doc := range strings.Split(string(raw), "\n---") {
				if !strings.Contains(doc, "kind: RemoteCluster") {
					continue
				}
				found = true
				var c infrav1.RemoteCluster
				if err := yaml.UnmarshalStrict([]byte(doc), &c); err != nil {
					t.Fatalf("the RemoteCluster of the sample does not match the API: %v", err)
				}
				if c.Spec.Safety == nil || c.Spec.Safety.Mode != safety.ModePreserveExisting {
					t.Fatalf("the sample must set spec.safety.mode: PreserveExisting, got %+v", c.Spec.Safety)
				}
				if !c.Spec.DisableVPN {
					t.Error("PreserveExisting requires spec.disableVPN: true")
				}
				if _, err := safety.ParamsFor(&c); err != nil {
					t.Errorf("the sample's spec.safety is rejected by the operator: %v", err)
				}
				if name == "hallym_remotecluster.yaml" {
					if c.Spec.Safety.Firewall == nil || !c.Spec.Safety.Firewall.Manage {
						t.Error("the Hallym host runs a default-deny ufw: the sample must set safety.firewall.manage")
					}
					if len(c.Spec.Safety.RuntimeExcludePaths) == 0 {
						t.Error("the Hallym host's runc belongs to Docker's containerd.io: the sample must set safety.runtimeExcludePaths")
					}
					if c.Spec.NodeInfo.SoftwareConfig.CnlabRuntime == nil || c.Spec.NodeInfo.SoftwareConfig.CnlabRuntime.CredentialsRef.Name == "" {
						t.Error("the runtime package needs registry credentials: the sample must reference them")
					}
				}
			}
			if !found {
				t.Fatal("no RemoteCluster in the sample")
			}
		})
	}
}
