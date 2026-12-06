package kubeadm

import (
	"errors"
	"os/exec"
	"strings"
	"testing"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	pkgruntime "dcn.ssu.ac.kr/infra/pkg/runtime"
	"dcn.ssu.ac.kr/infra/pkg/safety"
	"dcn.ssu.ac.kr/infra/pkg/ssh/sshtest"
)

func TestNginxEdgeProxyConfigUsesSiteAndNodeIPsSeparately(t *testing.T) {
	config, err := nginxEdgeProxyConfig("203.0.113.10", "10.0.0.5")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"server_name 203.0.113.10;",
		"return 308 https://203.0.113.10$request_uri;",
		"proxy_pass http://10.0.0.5:30082/;",
		"proxy_pass http://10.0.0.5:30083;",
		"proxy_pass http://10.0.0.5:30802;",
		"proxy_pass http://10.0.0.5:30728;",
		"proxy_pass http://10.0.0.5:32300;",
		"proxy_pass http://10.0.0.5:30828;",
		"proxy_pass http://10.0.0.5:31901;",
		"proxy_pass http://10.0.0.5:31004;",
		"proxy_pass http://10.0.0.5:30090;",
	} {
		if !strings.Contains(config, want) {
			t.Errorf("Nginx config missing %q", want)
		}
	}
	for _, stale := range []string{"__SITE_IP__", "__NODE_IP__"} {
		if strings.Contains(config, stale) {
			t.Errorf("Nginx config still contains template value %q", stale)
		}
	}
}

func TestNginxEdgeProxyRejectsInvalidAddresses(t *testing.T) {
	for _, tc := range []struct {
		siteIP string
		nodeIP string
	}{
		{siteIP: "example.com", nodeIP: "10.0.0.5"},
		{siteIP: "203.0.113.10", nodeIP: "node.internal"},
	} {
		if _, err := nginxEdgeProxyConfig(tc.siteIP, tc.nodeIP); err == nil {
			t.Errorf("nginxEdgeProxyConfig(%q, %q) succeeded; want invalid-IP error", tc.siteIP, tc.nodeIP)
		}
	}
}

func TestNginxEdgeProxyStepsAreValidShell(t *testing.T) {
	install, err := nginxEdgeProxyInstallStep("203.0.113.10", "10.0.0.5")
	if err != nil {
		t.Fatal(err)
	}
	for name, script := range map[string]string{
		"preflight":      nginxEdgeProxyPreflightStep(),
		"install":        install,
		"nginx firewall": ufwAllowRulesStep("allow 80/tcp", "allow 8443:8448/tcp"),
	} {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(script)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s step has invalid shell syntax: %v\n%s", name, err, output)
		}
	}
}

func TestUFWRulesIncludeHTTPSAndWorkspaceSSHPorts(t *testing.T) {
	listeners := ufwAllowRulesStep(
		"allow 80/tcp",
		"allow 443/tcp",
		"allow 8443:8448/tcp",
		"allow 8450/tcp",
	)
	for _, rule := range []string{
		"sudo ufw allow 80/tcp comment 'cnlab-provisioner'",
		"sudo ufw allow 443/tcp comment 'cnlab-provisioner'",
		"sudo ufw allow 8443:8448/tcp comment 'cnlab-provisioner'",
		"sudo ufw allow 8450/tcp comment 'cnlab-provisioner'",
	} {
		if !strings.Contains(listeners, rule) {
			t.Errorf("HTTPS firewall step missing %q", rule)
		}
	}

	nodePorts := ufwAllowRulesStep("allow 30000:32767/tcp")
	if !strings.Contains(nodePorts, "sudo ufw allow 30000:32767/tcp comment 'cnlab-provisioner'") {
		t.Fatal("workspace SSH firewall step must allow the TCP NodePort range")
	}
}

func TestInitializeControlPlaneAddsNginxToPostInitWhenUserFacingIPSet(t *testing.T) {
	stubs := sshtest.NewStubs(t)
	stubs.Write("ip", `#!/bin/sh
if [ "$1" = "-4" ]; then
  echo "1.1.1.1 via 10.0.0.1 dev eth0 src 10.0.0.5"
else
  echo "2: eth0 inet 10.0.0.5/24 scope global eth0"
fi
`)
	client := fakeNode(t, stubs)
	cluster := &infrav1.RemoteCluster{}
	cluster.Spec.DisableVPN = true
	cluster.Spec.UserFacingIP = "203.0.113.10"
	cluster.Spec.NodeInfo.SoftwareConfig.KubernetesVersion = "1.34.0"
	wantErr := errors.New("captured phases")
	var got []ProvisionPhase
	phaseHookForTest = func(phases []ProvisionPhase) error {
		got = phases
		return wantErr
	}
	t.Cleanup(func() { phaseHookForTest = nil })

	_, err := InitializeControlPlane(client, cluster, 0, nil, pkgruntime.Config{})
	if !errors.Is(err, wantErr) {
		t.Fatalf("InitializeControlPlane error = %v, want hook error", err)
	}

	var cleanup, postInit *ProvisionPhase
	for i := range got {
		switch got[i].Name {
		case "Cleanup":
			cleanup = &got[i]
		case "Post-Init":
			postInit = &got[i]
		}
	}
	if cleanup == nil || !strings.Contains(cleanup.Steps[0], "nginx-edge-proxy-managed") {
		t.Fatal("Nginx preflight must run before cleanup changes the host")
	}
	if postInit == nil || !strings.Contains(strings.Join(postInit.Steps, "\n"), "nginx -t") {
		t.Fatal("Nginx config install must run in the control-plane Post-init phase")
	}
	postInitText := strings.Join(postInit.Steps, "\n")
	for _, rule := range []string{"allow 80/tcp", "allow 443/tcp", "allow 8443:8448/tcp", "allow 8450/tcp", "allow 30000:32767/tcp"} {
		if !strings.Contains(postInitText, rule) {
			t.Errorf("control-plane Post-init firewall rules missing %q", rule)
		}
	}
}

func TestInitializeControlPlaneRejectsNginxWithPreserveExisting(t *testing.T) {
	stubs := sshtest.NewStubs(t)
	stubs.Write("ip", `#!/bin/sh
if [ "$1" = "-4" ]; then
  echo "1.1.1.1 via 10.0.0.1 dev eth0 src 10.0.0.5"
else
  echo "2: eth0 inet 10.0.0.5/24 scope global eth0"
fi
`)
	cluster := &infrav1.RemoteCluster{}
	cluster.Spec.DisableVPN = true
	cluster.Spec.UserFacingIP = "203.0.113.10"
	cluster.Spec.NodeInfo.SoftwareConfig.KubernetesVersion = "1.34.0"
	cluster.Spec.Safety = &infrav1.SafetyConfig{Mode: safety.ModePreserveExisting}

	_, err := InitializeControlPlane(fakeNode(t, stubs), cluster, 0, nil, pkgruntime.Config{})
	if err == nil || !strings.Contains(err.Error(), "not supported with spec.safety.mode=PreserveExisting") {
		t.Fatalf("InitializeControlPlane error = %v, want PreserveExisting compatibility error", err)
	}
}

func TestWorkerNodePortFirewallRulesRespectPreserveExistingOptIn(t *testing.T) {
	standard := phaseText(t, captureWorker(t, testCluster("worker", "cpu", false)), "kubeadm Join")
	if !strings.Contains(standard, "allow 30000:32767/tcp") {
		t.Fatal("standard worker join must allow the TCP NodePort range")
	}

	safeWithoutOptIn := testCluster("worker", "cpu", true)
	safe := phaseText(t, captureWorker(t, safeWithoutOptIn), "kubeadm Join")
	if strings.Contains(safe, "allow 30000:32767/tcp") {
		t.Fatal("PreserveExisting must not modify UFW without firewall.manage")
	}

	safeWithOptIn := testCluster("worker", "cpu", true)
	safeWithOptIn.Spec.Safety.Firewall = &infrav1.SafetyFirewall{Manage: true}
	safe = phaseText(t, captureWorker(t, safeWithOptIn), "kubeadm Join")
	if !strings.Contains(safe, "allow 30000:32767/tcp") {
		t.Fatal("PreserveExisting with firewall.manage must allow the TCP NodePort range")
	}
}
