package controller

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"dcn.ssu.ac.kr/infra/pkg/kubeadm"
)

// httpsSetters is what every site gets: each browser-facing address is built from
// its own userFacingIP (nothing is fixed to one site's address).
func httpsSetters(site, node string) map[string]string {
	return map[string]string{
		"SITE_IP":                               site,
		"NODE_IP":                               node,
		"SITE_REGISTRY":                         site + ":8444",
		"JUPYTERHUB_PUBLIC_URL":                 "https://" + site,
		"NEXT_PUBLIC_KC_URL":                    "https://" + site,
		"NEXT_PUBLIC_QUOTA_API":                 "/api", // same origin as the portal: no address at all
		"NEXT_PUBLIC_ADMIN_EXTERNAL_MONITORING": "https://" + site + ":8443/",
		"GRAFANA_PUBLIC_URL":                    "https://" + site + ":8445",
		"EG_KERNELSPECS_NFS_SERVER":             node,
	}
}

func TestMLPlatformNetworkSetters(t *testing.T) {
	cluster := node("cp", "c1", "control-plane")
	cluster.Spec.Host = "10.0.0.5"

	tests := []struct {
		name         string
		userFacingIP string
		want         map[string]string
	}{
		{
			name: "legacy node URLs when no user-facing IP is set",
			want: map[string]string{
				"JUPYTERHUB_PUBLIC_URL":                 "http://10.0.0.5:30080",
				"NEXT_PUBLIC_KC_URL":                    "http://10.0.0.5:30090",
				"NEXT_PUBLIC_QUOTA_API":                 "http://10.0.0.5:30082",
				"NEXT_PUBLIC_ADMIN_EXTERNAL_MONITORING": "http://10.0.0.5:30802/",
				"EG_KERNELSPECS_NFS_SERVER":             "10.0.0.5",
			},
		},
		{
			name:         "HTTPS URLs follow userFacingIP 203.0.113.10",
			userFacingIP: "203.0.113.10",
			want:         httpsSetters("203.0.113.10", "10.0.0.5"),
		},
		{
			name:         "HTTPS URLs follow userFacingIP 198.51.100.77",
			userFacingIP: "198.51.100.77",
			want:         httpsSetters("198.51.100.77", "10.0.0.5"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster.Spec.UserFacingIP = tt.userFacingIP
			if got := mlPlatformNetworkSetters(cluster); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("mlPlatformNetworkSetters() = %#v, want %#v", got, tt.want)
			}
		})
	}
}

// spec.host is the SSH address and can be a NATed public IP: the NFS server and
// the node address must be the internal control-plane IP from the join command.
func TestMLPlatformNetworkSettersUseInternalNodeIPFromJoinCommand(t *testing.T) {
	cluster := node("cp", "c1", "control-plane")
	cluster.Spec.Host = "34.158.196.82"
	cluster.Spec.UserFacingIP = "203.0.113.10"
	cluster.Status.JoinCommand = "kubeadm join 172.168.0.206:6443 --token abcdef.0123456789abcdef --discovery-token-ca-cert-hash sha256:00"

	got := mlPlatformNetworkSetters(cluster)
	if got["EG_KERNELSPECS_NFS_SERVER"] != "172.168.0.206" || got["NODE_IP"] != "172.168.0.206" {
		t.Errorf("NFS server / NODE_IP = %q / %q, want the join-command address 172.168.0.206",
			got["EG_KERNELSPECS_NFS_SERVER"], got["NODE_IP"])
	}
	if got["JUPYTERHUB_PUBLIC_URL"] != "https://203.0.113.10" {
		t.Errorf("JUPYTERHUB_PUBLIC_URL = %q", got["JUPYTERHUB_PUBLIC_URL"])
	}

	cluster.Spec.UserFacingIP = ""
	got = mlPlatformNetworkSetters(cluster)
	if got["EG_KERNELSPECS_NFS_SERVER"] != "172.168.0.206" {
		t.Errorf("NFS server = %q, want 172.168.0.206", got["EG_KERNELSPECS_NFS_SERVER"])
	}
	if got["NEXT_PUBLIC_KC_URL"] != "http://34.158.196.82:30090" {
		t.Errorf("browser URLs must keep using spec.host, got %q", got["NEXT_PUBLIC_KC_URL"])
	}

	// The cached join command is used while the status is not yet written.
	cluster.Status.JoinCommand = ""
	cluster.Annotations = map[string]string{annotationJoinCmdCache: "kubeadm join 10.8.0.1:6443 --token a.b"}
	if got := controlPlaneNodeIP(cluster); got != "10.8.0.1" {
		t.Errorf("controlPlaneNodeIP from cached join command = %q, want 10.8.0.1", got)
	}
}

func TestCreateOverlaysPassesUserFacingIPToPackageVariant(t *testing.T) {
	cluster := node("cp", "c1", "control-plane")
	cluster.Spec.Host = "10.0.0.5"
	cluster.Spec.UserFacingIP = "203.0.113.10"
	cluster.Spec.GitConfig.UpstreamPlatformRepo = "platform"
	cluster.Spec.GitConfig.PackageRevision = "v1"
	r := newTestReconciler(t)

	if err := r.createOverlaysPlusPostInstallPackageVariants(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}

	got, ok := getPV(t, r, "ml-system-variant-c1")
	if !ok {
		t.Fatal("expected ml-system PackageVariant")
	}
	mutators, found, err := unstructured.NestedSlice(got.Object, "spec", "pipeline", "mutators")
	if err != nil || !found || len(mutators) == 0 {
		t.Fatalf("expected apply-setters mutator, found=%v err=%v", found, err)
	}
	mutator, ok := mutators[0].(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected mutator: %#v", mutators[0])
	}
	configMap, ok := mutator["configMap"].(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected apply-setters configMap: %#v", mutator["configMap"])
	}

	for key, want := range httpsSetters(cluster.Spec.UserFacingIP, "10.0.0.5") {
		if got := configMap[key]; got != want {
			t.Errorf("apply-setters %s = %v, want %q", key, got, want)
		}
	}
}

func TestReconcileReadyControlPlaneUpdatesUserFacingIP(t *testing.T) {
	srv := startFakeSSH(t, func(string) (string, string, int) {
		return "", "", 0
	})
	cluster := readyCP(srv)
	cluster.Spec.UserFacingIP = "203.0.113.10"
	cluster.Spec.GitConfig.UpstreamPlatformRepo = "platform"
	cluster.Spec.GitConfig.PackageRevision = "v1"
	cluster.Annotations[annotationNodeProvisionCreated] = "true"
	cluster.Annotations[annotationCoreVariantsCreated] = "true"
	cluster.Annotations[annotationPkgVariantsCreated] = "true"
	cluster.Annotations[annotationPackageVariantsUserFacingIP] = "192.0.2.10"
	cluster.Annotations[annotationNginxUserFacingIP] = "203.0.113.10"
	cluster.Annotations[annotationNginxConfigVersion] = kubeadm.NginxConfigVersion
	cluster.Annotations[annotationJoinTokenRefreshedAt] = time.Now().UTC().Format(time.RFC3339)
	r := newTestReconciler(t, cluster)

	if _, err := r.Reconcile(context.Background(), reqFor(cluster)); err != nil {
		t.Fatal(err)
	}

	got, ok := getPV(t, r, "ml-system-variant-"+cluster.Spec.ClusterName)
	if !ok {
		t.Fatal("expected ml-system PackageVariant to be reconciled")
	}
	mutators, found, err := unstructured.NestedSlice(got.Object, "spec", "pipeline", "mutators")
	if err != nil || !found || len(mutators) == 0 {
		t.Fatalf("expected apply-setters mutator, found=%v err=%v", found, err)
	}
	mutator, ok := mutators[0].(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected mutator: %#v", mutators[0])
	}
	configMap, ok := mutator["configMap"].(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected apply-setters configMap: %#v", mutator["configMap"])
	}
	if got := configMap["SITE_IP"]; got != "203.0.113.10" {
		t.Errorf("SITE_IP setter = %v, want %q", got, "203.0.113.10")
	}
	if got := getRC(t, r, cluster.Name).Annotations[annotationPackageVariantsUserFacingIP]; got != "203.0.113.10" {
		t.Errorf("recorded user-facing IP = %q, want %q", got, "203.0.113.10")
	}
}

func TestSyncNginxEdgeProxyUpdatesAndRemovesManagedConfig(t *testing.T) {
	srv := startFakeSSH(t, func(script string) (string, string, int) {
		if strings.Contains(script, "ip -4 route get 1.1.1.1") {
			return "1.1.1.1 via 10.0.0.1 dev eth0 src 10.0.0.5\n", "", 0
		}
		return "", "", 0
	})
	cluster := readyCP(srv)
	cluster.Spec.UserFacingIP = "203.0.113.10"
	r := newTestReconciler(t, sshSecretObj(), cluster)

	if err := r.syncNginxEdgeProxy(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}
	if got := getRC(t, r, cluster.Name).Annotations[annotationNginxUserFacingIP]; got != "203.0.113.10" {
		t.Fatalf("recorded Nginx IP = %q, want %q", got, "203.0.113.10")
	}
	if script := srv.find("nginx -t"); !strings.Contains(script, "server_name 203.0.113.10;") {
		t.Fatalf("Nginx install script did not contain configured address:\n%s", script)
	}

	cluster.Spec.UserFacingIP = ""
	if err := r.syncNginxEdgeProxy(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}
	if _, ok := getRC(t, r, cluster.Name).Annotations[annotationNginxUserFacingIP]; ok {
		t.Fatal("Nginx address annotation should be removed when the field is cleared")
	}
	if script := srv.find(`sudo rm -f "$CONFIG"`); script == "" {
		t.Fatal("expected managed Nginx config removal script to be sent over SSH")
	}
}
