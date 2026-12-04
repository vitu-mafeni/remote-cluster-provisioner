package safety

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// cleanupEnv adds stubs of the network tools to stubEnv. Every call of iptables, ip and sysctl is logged in the returned file.
func cleanupEnv(t *testing.T) (dir string, env []string, logFile string) {
	t.Helper()
	dir, env = stubEnv(t)
	logFile = filepath.Join(dir, "net.log")
	w := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ipt := `echo "$0 $*" >> "$FAKE_NET_LOG"
case "$*" in
  "-t filter -S") printf '%s\n' "-P INPUT ACCEPT" "-P FORWARD DROP" "-P OUTPUT ACCEPT" "-N DOCKER" "-N DOCKER-USER" "-N KUBE-FIREWALL" "-N KUBE-FORWARD" "-N CILIUM_INPUT" "-N CILIUM_FORWARD" "-N ufw-before-input" ;;
  "-t nat -S") printf '%s\n' "-P PREROUTING ACCEPT" "-N DOCKER" "-N KUBE-SERVICES" ;;
  "-t filter -L INPUT --line-numbers -n") printf '%s\n' "Chain INPUT (policy ACCEPT)" "num  target     prot opt source               destination" "1    ufw-before-input  all  --  0.0.0.0/0  0.0.0.0/0" "2    KUBE-FIREWALL  all  --  0.0.0.0/0  0.0.0.0/0" "3    CILIUM_INPUT  all  --  0.0.0.0/0  0.0.0.0/0" ;;
  "-t filter -L FORWARD --line-numbers -n") printf '%s\n' "Chain FORWARD (policy DROP)" "num  target     prot opt source               destination" "1    DOCKER-USER  all  --  0.0.0.0/0  0.0.0.0/0" "2    KUBE-FORWARD  all  --  0.0.0.0/0  0.0.0.0/0" "3    DOCKER  all  --  0.0.0.0/0  0.0.0.0/0" ;;
  "-t nat -L PREROUTING --line-numbers -n") printf '%s\n' "Chain PREROUTING (policy ACCEPT)" "num  target     prot opt source               destination" "1    DOCKER  all  --  0.0.0.0/0  0.0.0.0/0" "2    KUBE-SERVICES  all  --  0.0.0.0/0  0.0.0.0/0" ;;
esac
exit 0
`
	w("iptables", ipt)
	w("ip6tables", ipt)
	w("ip", `echo "ip $*" >> "$FAKE_NET_LOG"
case "$*" in
  "-4 rule show") printf '9:\tfrom all fwmark 0x200/0xf00 lookup 2004\n100:\tfrom all lookup local\n32766:\tfrom all lookup main\n' ;;
  "-6 rule show") printf '0:\tfrom all lookup local\n32766:\tfrom all lookup main\n' ;;
esac
exit 0
`)
	w("mountpoint", "exit 1\n") // nothing of Cilium is mounted any more
	w("sysctl", `echo "sysctl $*" >> "$FAKE_NET_LOG"
case "$1" in -n) echo "${FAKE_RP:-0}" ;; esac
exit 0
`)
	env = append(env, "FAKE_NET_LOG="+logFile)
	return dir, env, logFile
}

func TestNetworkLeftoverCleanupRemovesOnlyKubeProxyAndCilium(t *testing.T) {
	dir, env, logFile := cleanupEnv(t)
	// paths of the script moved into the test directory
	bpf := filepath.Join(dir, "bpf")
	run := filepath.Join(dir, "run-cilium")
	drop := filepath.Join(dir, "99-zzz-override_cilium.conf")
	for _, d := range []string{filepath.Join(bpf, "cilium", "devices"), filepath.Join(bpf, "tc", "globals"), filepath.Join(run, "cgroupv2")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{filepath.Join(bpf, "tc", "globals", "cilium_policy_1"), filepath.Join(bpf, "tc", "globals", "other_tool_map"), drop} {
		if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ledger := filepath.Join(dir, "ledger")
	if err := os.WriteFile(ledger, []byte("sysctl-baseline net.ipv4.conf.all.rp_filter=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	script := NetworkLeftoverCleanupStep()
	script = strings.ReplaceAll(script, "/sys/fs/bpf", bpf)
	script = strings.ReplaceAll(script, "/run/cilium", run)
	script = strings.ReplaceAll(script, "/etc/sysctl.d/99-zzz-override_cilium.conf", drop)
	if out, code := runScript(t, env, "L="+ledger+"\n"+script); code != 0 {
		t.Fatalf("the clean-up must not fail (%d): %s", code, out)
	}
	b, _ := os.ReadFile(logFile)
	log := string(b)

	// the jumps to their chains are deleted, highest rule number first; the owners' rules at the other numbers are not
	idx := func(s string) int { return strings.Index(log, s) }
	for _, want := range []string{"-t filter -D INPUT 3", "-t filter -D INPUT 2", "-t filter -D FORWARD 2", "-t nat -D PREROUTING 2",
		"-t filter -F KUBE-FORWARD", "-t filter -X KUBE-FORWARD", "-t filter -X CILIUM_INPUT", "-t filter -X CILIUM_FORWARD", "-t nat -X KUBE-SERVICES"} {
		if idx(want) < 0 {
			t.Errorf("missing %q in:\n%s", want, log)
		}
	}
	if idx("-t filter -D INPUT 3") > idx("-t filter -D INPUT 2") {
		t.Error("rules must be deleted from the highest number down, or the numbers shift")
	}
	for _, bad := range []string{"-D INPUT 1\n", "-D FORWARD 1\n", "-D FORWARD 3\n", "-D PREROUTING 1\n", "-F DOCKER", "-X DOCKER", "-F INPUT", "-F FORWARD", "-X ufw", " -Z"} {
		if idx(bad) >= 0 {
			t.Errorf("the clean-up touched the owners' rules: %q in:\n%s", bad, log)
		}
	}
	mod := regexp.MustCompile(`(?m)^\S+ -t \w+ -([DFX]) (\S+)`)
	for _, m := range mod.FindAllStringSubmatch(log, -1) {
		if m[1] != "D" && !strings.HasPrefix(m[2], "KUBE-") && !strings.HasPrefix(m[2], "CILIUM_") {
			t.Errorf("flush or delete of a chain that is not kube-proxy's or Cilium's: %v", m)
		}
	}
	// both IP versions
	if !strings.Contains(log, "ip6tables -t filter -D INPUT 3") {
		t.Error("ip6tables is cleaned like iptables")
	}
	// Cilium's ip rule, and only that
	if !strings.Contains(log, "ip -4 rule del priority 9") {
		t.Errorf("Cilium's ip rule (lookup 2004) must be deleted:\n%s", log)
	}
	for _, bad := range []string{"priority 100", "priority 32766", "priority 0"} {
		if strings.Contains(log, "rule del "+bad) {
			t.Errorf("a system ip rule was deleted: %s", bad)
		}
	}
	// files: Cilium's pins and drop-in go, another tool's BPF map stays
	for _, gone := range []string{filepath.Join(bpf, "cilium"), filepath.Join(bpf, "tc", "globals", "cilium_policy_1"), run, drop} {
		if _, err := os.Stat(gone); err == nil {
			t.Errorf("%s should have been removed", gone)
		}
	}
	if _, err := os.Stat(filepath.Join(bpf, "tc", "globals", "other_tool_map")); err != nil {
		t.Error("another tool's pinned BPF map was removed")
	}
	// the host's rp_filter is put back to what it was before Cilium
	if !strings.Contains(log, "sysctl -w net.ipv4.conf.all.rp_filter=1") {
		t.Errorf("rp_filter must be restored to the recorded 1:\n%s", log)
	}
}

func TestNetworkLeftoverCleanupWithoutBaselineLeavesTheSysctlAlone(t *testing.T) {
	dir, env, logFile := cleanupEnv(t)
	ledger := filepath.Join(dir, "ledger")
	if err := os.WriteFile(ledger, []byte("file /etc/crictl.yaml\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(NetworkLeftoverCleanupStep(), "/sys/fs/bpf", filepath.Join(dir, "bpf"))
	script = strings.ReplaceAll(script, "/run/cilium", filepath.Join(dir, "run"))
	script = strings.ReplaceAll(script, "/etc/sysctl.d/99-zzz-override_cilium.conf", filepath.Join(dir, "none.conf"))
	if out, code := runScript(t, env, "L="+ledger+"\n"+script); code != 0 {
		t.Fatalf("(%d) %s", code, out)
	}
	b, _ := os.ReadFile(logFile)
	if strings.Contains(string(b), "sysctl -w") {
		t.Errorf("without a recorded baseline no sysctl is written:\n%s", b)
	}
}

func TestResetScriptRemovesTheKubeconfigRefreshUnitsOfTheLedger(t *testing.T) {
	reset := ResetScript()
	for _, want := range []string{"/usr/local/bin/kubeconfig-refresh.sh", "/etc/systemd/system/kubeconfig-refresh.service",
		"/etc/systemd/system/kubeconfig-refresh.timer", "for ipt in iptables ip6tables"} {
		if !strings.Contains(reset, want) {
			t.Errorf("the reset script lacks %q", want)
		}
	}
	// the controller's step writes exactly the entries the reset script reads
	dir, env := stubEnv(t)
	if out, code := runScript(t, env, withLedger(KubeconfigRefreshLedgerStep(), dir)); code != 0 {
		t.Fatalf("(%d) %s", code, out)
	}
	b, err := os.ReadFile(filepath.Join(dir, "ledger"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"file /usr/local/bin/kubeconfig-refresh.sh", "file /etc/systemd/system/kubeconfig-refresh.service",
		"file /etc/systemd/system/kubeconfig-refresh.timer", "unit kubeconfig-refresh.timer"} {
		if !strings.Contains(string(b), want+"\n") {
			t.Errorf("ledger lacks %q:\n%s", want, b)
		}
	}
	// the host's rp_filter is recorded before Cilium starts
	found := false
	for _, s := range SystemSettingsSteps(Params{}) {
		if strings.Contains(s, "sysctl-baseline net.ipv4.conf.all.rp_filter=") {
			found = true
		}
	}
	if !found {
		t.Error("the System Settings phase must record net.ipv4.conf.all.rp_filter in the ledger")
	}
}
