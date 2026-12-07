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

func TestInitializeControlPlaneAddsNginxConfigOnlyWithPreserveExisting(t *testing.T) {
	for _, manage := range []bool{false, true} {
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
		if manage {
			cluster.Spec.Safety.Firewall = &infrav1.SafetyFirewall{Manage: true}
		}
		wantErr := errors.New("captured phases")
		var got []ProvisionPhase
		phaseHookForTest = func(phases []ProvisionPhase) error {
			got = phases
			return wantErr
		}
		t.Cleanup(func() { phaseHookForTest = nil })

		// startPhase 1 skips the host preflight (no real host behind the fake node).
		_, err := InitializeControlPlane(fakeNode(t, stubs), cluster, 1, nil, pkgruntime.Config{})
		if !errors.Is(err, wantErr) {
			t.Fatalf("InitializeControlPlane error = %v, want hook error", err)
		}

		cleanup := strings.Join(got[0].Steps, "\n")
		if got[0].Name != "Cleanup" || !strings.Contains(got[0].Steps[0], "cnlab_nginx_existing") {
			t.Fatal("PreserveExisting Nginx preflight must be the first Cleanup step")
		}
		if strings.Contains(cleanup, "refusing to replace host proxy configuration") {
			t.Fatal("PreserveExisting must not run the standard preflight that refuses an existing Nginx")
		}
		postInit := phaseText(t, got, "Post-Init")
		for _, want := range []string{"cnlab_nginx_existing", "rollback", "conflicting server name", "systemctl reload nginx", "cnlab_apt_install nginx"} {
			if !strings.Contains(postInit, want) {
				t.Errorf("PreserveExisting Post-Init Nginx step missing %q", want)
			}
		}
		for _, banned := range []string{"apt-get install -y nginx", "apt-get update", "\nsudo install -d -m 700 /etc/nginx/tls"} {
			if strings.Contains(postInit, banned) {
				t.Errorf("PreserveExisting Post-Init must not contain %q", banned)
			}
		}
		if has := strings.Contains(postInit, "allow 443/tcp"); has != manage {
			t.Errorf("firewall.manage=%t: HTTPS ufw rules present = %t", manage, has)
		}
	}
}

func TestNginxSafeStepsAreValidShell(t *testing.T) {
	pre, err := nginxEdgeProxySafePreflightStep("203.0.113.10")
	if err != nil {
		t.Fatal(err)
	}
	install, err := nginxEdgeProxySafeInstallStep("203.0.113.10", "10.0.0.5")
	if err != nil {
		t.Fatal(err)
	}
	for name, script := range map[string]string{"safe preflight": pre, "safe install": install} {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(script)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s step has invalid shell syntax: %v\n%s", name, err, output)
		}
	}
	if _, err := nginxEdgeProxySafePreflightStep("not-an-ip"); err == nil {
		t.Error("safe preflight must reject an invalid user-facing IP")
	}
}

// TestNginxExistingChecks runs the read-only checks against stubbed host tools.
func TestNginxExistingChecks(t *testing.T) {
	const (
		ours    = "/etc/nginx/conf.d/remote-cluster-provisioner.conf"
		include = "# configuration file /etc/nginx/nginx.conf:\nhttp {\n    include /etc/nginx/conf.d/*.conf;\n}\n"
	)
	cases := []struct {
		name, active, dump, ss string
		nginxTFails            bool
		wantRefusal            string
	}{
		{name: "existing nginx with other sites", active: "0", dump: include + "# configuration file /etc/nginx/sites-enabled/app:\nserver {\n    server_name app.example.org;\n}\n",
			ss: `LISTEN 0 511 0.0.0.0:443 0.0.0.0:* users:(("nginx",pid=1,fd=6))`},
		{name: "our own earlier config is not a clash", active: "0", dump: include + "# configuration file " + ours + ":\nserver {\n    server_name 203.0.113.10;\n}\n"},
		{name: "not running", active: "3", dump: include, wantRefusal: "not running"},
		{name: "invalid host config", active: "0", dump: include, nginxTFails: true, wantRefusal: "already invalid"},
		{name: "conf.d not included", active: "0", dump: "# configuration file /etc/nginx/nginx.conf:\nhttp {}\n", wantRefusal: "does not include /etc/nginx/conf.d"},
		{name: "server_name clash", active: "0", dump: include + "# configuration file /etc/nginx/sites-enabled/site:\nserver {\n    server_name example.org 203.0.113.10;\n}\n", wantRefusal: "/etc/nginx/sites-enabled/site already has a server block"},
		{name: "port owned by another process", active: "0", dump: include, ss: `LISTEN 0 4096 *:8443 *:* users:(("java",pid=9,fd=3))`, wantRefusal: "in use by another process"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stubs := sshtest.NewStubs(t)
			stubs.Write("sudo", "#!/bin/bash\nexec \"$@\"\n")
			stubs.Write("systemctl", "#!/bin/bash\nexit "+tc.active+"\n")
			nginxT := "exit 0"
			if tc.nginxTFails {
				nginxT = "echo 'emerg: unknown directive' >&2; exit 1"
			}
			stubs.Write("nginx", "#!/bin/bash\nif [ \"$1\" = -T ]; then printf '%b' '"+tc.dump+"'; exit 0; fi\n"+nginxT+"\n")
			// ss is asked one port at a time ("sport = :PORT"); answer with tc.ss when it listens there.
			stubs.Write("ss", "#!/bin/bash\nline='"+tc.ss+"'\np=\"${*: -1}\"; p=${p##*:}\ncase \"$line\" in *\":$p \"*) echo \"$line\" ;; esac\n")

			script := "set -eu\nSITE_IP=203.0.113.10\nCONFIG=" + ours + "\n" + nginxSafeCheckFuncs + "cnlab_nginx_existing\necho CHECKS-OK\n"
			cmd := exec.Command("bash", "-c", script)
			cmd.Env = stubs.Env()
			out, err := cmd.CombinedOutput()
			if tc.wantRefusal == "" {
				if err != nil || !strings.Contains(string(out), "CHECKS-OK") {
					t.Fatalf("checks refused an acceptable host: %v\n%s", err, out)
				}
				return
			}
			if err == nil || !strings.Contains(string(out), safety.RefusedMarker) || !strings.Contains(string(out), tc.wantRefusal) {
				t.Fatalf("want refusal %q with %s, got err=%v\n%s", tc.wantRefusal, safety.RefusedMarker, err, out)
			}
		})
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

func TestNginxCertRenewStepIsValidAndOnlyRenewsTheProvisionersCert(t *testing.T) {
	step, err := nginxCertRenewStep("203.0.113.10")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(step)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("renew step has invalid shell syntax: %v\n%s", err, out)
	}
	for _, want := range []string{
		"-checkend 2592000", // 30 days before expiry
		"[ ! -e /etc/nginx/tls/.remote-cluster-provisioner-selfsigned ]", // operator's own cert: untouched
		`if [ "$RENEWED" = 1 ]; then`,                                    // reload only after a renewal
	} {
		if !strings.Contains(step, want) {
			t.Errorf("renew step missing %q", want)
		}
	}
	if _, err := nginxCertRenewStep("bad"); err == nil {
		t.Error("renew step must reject an invalid user-facing IP")
	}
}

// TestNginxCertRenewStepBehaviour runs the step with the paths redirected into a
// temp dir and openssl/nginx/systemctl stubbed.
func TestNginxCertRenewStepBehaviour(t *testing.T) {
	for _, tc := range []struct {
		name              string
		ourCert, expiring bool
		wantRenew         bool
	}{
		{"own cert, valid", true, false, false},
		{"own cert, expiring", true, true, true},
		{"operator cert, expiring", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stubs := sshtest.NewStubs(t)
			stubs.Write("sudo", "#!/bin/bash\nexec \"$@\"\n")
			stubs.Write("systemctl", "#!/bin/bash\necho \"$*\" >> \"$FAKE_LOG/systemctl\"\n")
			stubs.Write("nginx", "#!/bin/bash\nexit 0\n")
			checkend := "0"
			if tc.expiring {
				checkend = "1"
			}
			// fingerprint matches the marker; -checkip passes; -checkend per case; req = generate.
			stubs.Write("openssl", `#!/bin/bash
case "$*" in
  *-fingerprint*) echo "sha256 Fingerprint=AA:BB" ;;
  *-checkip*) exit 0 ;;
  *-checkend*) exit `+checkend+` ;;
  req*) echo "$*" >> "$FAKE_LOG/openssl-req"; for a in "$@"; do case "$prev" in -keyout|-out) : > "$a";; esac; prev=$a; done ;;
esac
`)
			tls := dir + "/tls"
			step, err := nginxCertRenewStep("203.0.113.10")
			if err != nil {
				t.Fatal(err)
			}
			step = strings.NewReplacer("/etc/nginx/tls", tls, nginxManagedConfigPath, dir+"/managed.conf").Replace(step)
			setup := "mkdir -p " + tls + " && echo cert > " + tls + "/platform.crt && echo key > " + tls + "/platform.key && : > " + dir + "/managed.conf"
			if tc.ourCert {
				setup += " && echo AA:BB > " + tls + "/.remote-cluster-provisioner-selfsigned"
			}
			cmd := exec.Command("bash", "-c", setup+"\n"+step)
			cmd.Env = stubs.Env()
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("renew step failed: %v\n%s", err, out)
			}
			renewed := stubs.Log("openssl-req") != ""
			reloaded := strings.Contains(stubs.Log("systemctl"), "reload nginx")
			if renewed != tc.wantRenew || reloaded != tc.wantRenew {
				t.Errorf("renewed=%t reloaded=%t, want %t\n%s", renewed, reloaded, tc.wantRenew, out)
			}
		})
	}
}
