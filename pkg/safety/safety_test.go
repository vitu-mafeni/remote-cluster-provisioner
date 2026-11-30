package safety

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
)

func clusterWith(s *infrav1.SafetyConfig, hw string, disableVPN bool) *infrav1.RemoteCluster {
	c := &infrav1.RemoteCluster{}
	c.Spec.NodeInfo.NodeType = "control-plane"
	c.Spec.NodeInfo.HardwareType = hw
	c.Spec.DisableVPN = disableVPN
	c.Spec.Safety = s
	return c
}

func TestEnabled(t *testing.T) {
	if Enabled(nil) || Enabled(clusterWith(nil, "cpu", true)) {
		t.Error("no safety block must mean Standard")
	}
	if Enabled(clusterWith(&infrav1.SafetyConfig{Mode: ModeStandard}, "cpu", true)) {
		t.Error("Standard must not enable the guard")
	}
	if !Enabled(clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting}, "cpu", true)) {
		t.Error("PreserveExisting must enable the guard")
	}
}

func TestParamsForValidation(t *testing.T) {
	bad := map[string]*infrav1.SafetyConfig{
		"gpu":     {GPUAllowList: []string{"0"}},
		"gpu2":    {GPUAllowList: []string{"GPU-xyz"}},
		"unit":    {ProtectedServices: []string{"docker; rm -rf /"}},
		"unit2":   {ProtectedServices: []string{"docker"}},
		"file":    {ProtectedFiles: []string{"/etc/a b"}},
		"file2":   {ProtectedFiles: []string{"etc/x"}},
		"file3":   {ProtectedFiles: []string{"/etc/$(id)"}},
		"file4":   {ProtectedFiles: []string{"/etc/../shadow"}},
		"variant": {SkipPackageVariants: []string{"Bad Name"}},
		"cidr":    {Firewall: &infrav1.SafetyFirewall{APIServerCIDRs: []string{"10.0.0.1"}}},
		"port":    {Firewall: &infrav1.SafetyFirewall{PodToHostPorts: []int32{70000}}},
	}
	for name, s := range bad {
		s.Mode = ModePreserveExisting
		if _, err := ParamsFor(clusterWith(s, "gpu", true)); err == nil {
			t.Errorf("%s: invalid value was accepted", name)
		}
	}

	p, err := ParamsFor(clusterWith(&infrav1.SafetyConfig{
		Mode:         ModePreserveExisting,
		GPUAllowList: []string{"GPU-FEF857C4-CF76-4BAF-97B3-FA5DE012EF80"},
	}, "gpu", true))
	if err != nil {
		t.Fatal(err)
	}
	if p.GPUAllowList[0] != "GPU-fef857c4-cf76-4baf-97b3-fa5de012ef80" {
		t.Errorf("GPU UUID must be normalised to nvidia-smi's lower-case form, got %q", p.GPUAllowList[0])
	}
	if !p.GPU || p.PodSubnet != DefaultPodSubnet || len(p.PodToHostPorts) != 2 {
		t.Errorf("unexpected defaults: %+v", p)
	}
	if len(p.SkipVariants) != 0 {
		t.Errorf("no PackageVariant is skipped by default (the GPU operator is deployed with safe values), got %v", p.SkipVariants)
	}
}

// facts builds a Facts map from KEY=VALUE lines.
func facts(lines ...string) Facts { return ParseFacts(strings.Join(lines, "\n")) }

func codes(fs []Finding, sev Severity) []string {
	var out []string
	for _, f := range fs {
		if f.Severity == sev {
			out = append(out, f.Code)
		}
	}
	return out
}

func hasCode(fs []Finding, sev Severity, code string) bool {
	for _, c := range codes(fs, sev) {
		if c == code {
			return true
		}
	}
	return false
}

const (
	gpu0 = "GPU-ef88bb32-418b-d5e3-1364-f0dff782fd82"
	gpu2 = "GPU-fef857c4-cf76-4baf-97b3-fa5de012ef80"
	gpu3 = "GPU-cb4e0ba4-87ff-9c58-8464-653ce1530fe6"
	gpu4 = "GPU-136f20c6-b6c5-2cd2-9d34-5cf9a37e2f36"
)

// hallym reproduces the facts of the Hallym DGX audit of 2026-11-27: Docker
// with six running containers, GPUs 0/1/4/5/6 busy, ufw default-deny, k3s
// remnants but no running Kubernetes, no swap.
func hallym() Facts {
	all := strings.Join([]string{gpu0, "GPU-e5fa1c11-3c1c-33b3-a530-dc0b608dd395", gpu2, gpu3, gpu4,
		"GPU-a0a62ef4-123d-12d8-2b4e-c25cac5e00a0", "GPU-dcfb6f7c-151a-6877-689d-cfa4024d0e5b", "GPU-15409ce3-ef95-b20b-c657-0f11b19d3a3e"}, ",") + ","
	return facts(
		"HOSTNAME=linux",
		"UNIT_kubelet=inactive", "UNIT_crio=inactive", "UNIT_k3s=inactive",
		"ADMIN_CONF=no", "KUBELET_CONF=no", "K3S_STATE=no", "CRIO_STATE=no", "CONTAINERS_STORAGE=no", "LEDGER=no",
		"PORTS=22,25,53,3000,3306,5555,7474,7687,9090,9100,20040,50050,50051,",
		"CIDRS=210.115.224.0/24,210.115.224.150/24,172.17.0.0/16,172.17.0.1/16,172.31.0.0/16,172.31.0.1/16,",
		"UFW=active", "SWAP=0", "DISK_USED_PCT=12", "NTP_SYNC=yes", "DOCKER_RUNNING=6",
		// The audit shows kubectl v1.33.6+k3s1: a k3s leftover shadows the kubectl package.
		"KUBECTL_K3S=yes",
		"GPU_UUIDS="+all,
		"GPU_BUSY="+gpu0+",212003;"+gpu4+",743719;",
	)
}

func hallymParams(allow ...string) Params {
	p, err := ParamsFor(clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting, GPUAllowList: allow}, "gpu", true))
	if err != nil {
		panic(err)
	}
	return p
}

func TestEvaluateHallymKubectlIsShadowedByK3s(t *testing.T) {
	p := hallymParams(gpu2, gpu3)
	fs := Evaluate(hallym(), p)
	b := Blocking(fs, p)
	if len(b) != 1 || b[0].Code != "kubectl-shadowed" {
		t.Fatalf("with the k3s kubectl leftover the only block must be kubectl-shadowed, got %v", b)
	}
	// The human removes the leftover (or handles KUBECONFIG and acknowledges).
	p.Acknowledged["kubectl-shadowed"] = true
	if b := Blocking(fs, p); len(b) != 0 {
		t.Errorf("kubectl-shadowed was acknowledged but still blocks: %v", b)
	}
	f := hallym()
	f["KUBECTL_K3S"] = "no"
	if b := Blocking(Evaluate(f, hallymParams(gpu2, gpu3)), hallymParams(gpu2, gpu3)); len(b) != 0 {
		t.Errorf("without the leftover nothing may block: %v", b)
	}
}

func TestEvaluateHallymIdleGPUsAreAllowed(t *testing.T) {
	p := hallymParams(gpu2, gpu3)
	facts := hallym()
	facts["KUBECTL_K3S"] = "no" // leftover removed
	fs := Evaluate(facts, p)
	if b := Blocking(fs, p); len(b) != 0 {
		t.Fatalf("the idle GPUs 2 and 3 on the Hallym host must be allowed, got blocks: %v", b)
	}
	if !hasCode(fs, SeverityWarn, "ufw-active") {
		t.Error("an active ufw must be reported when the operator does not manage it")
	}
	if !hasCode(fs, SeverityInfo, "docker-running") {
		t.Error("running Docker containers must be reported")
	}
}

func TestEvaluateHallymBusyAndUnlistedGPUs(t *testing.T) {
	// GPU 4 runs a job at 100%: handing it to the platform would disturb it.
	p := hallymParams(gpu4)
	fs := Evaluate(hallym(), p)
	if !hasCode(fs, SeverityBlock, "gpu-allowlist-busy") {
		t.Fatalf("a busy GPU must block, got %v", fs)
	}
	// It can be acknowledged by a human, no other block can.
	p.Acknowledged["gpu-allowlist-busy"] = true
	p.Acknowledged["kubectl-shadowed"] = true
	if b := Blocking(fs, p); len(b) != 0 {
		t.Errorf("the busy GPU was acknowledged but still blocks: %v", b)
	}

	if !hasCode(Evaluate(hallym(), hallymParams()), SeverityBlock, "gpu-allowlist-required") {
		t.Error("a GPU node without an allow-list must block: no GPU is exposed by default")
	}
	if !hasCode(Evaluate(hallym(), hallymParams("GPU-00000000-0000-0000-0000-000000000000")), SeverityBlock, "gpu-allowlist-unknown") {
		t.Error("a UUID that is not on the host must block")
	}
}

// korea reproduces the Korea University R760 audit: a running k3s, an
// upper-case hostname, a disk that is 95% full, swap on and one idle GPU.
func koreaFacts() Facts {
	return facts(
		"HOSTNAME=AIBOX-KOU-A-PowerEdge-R760",
		"UNIT_k3s=active", "UNIT_kubelet=inactive", "UNIT_crio=inactive",
		"ADMIN_CONF=no", "KUBELET_CONF=no", "K3S_STATE=yes", "LEDGER=no",
		"PORTS=22,6443,10250,10256,10257,10259,",
		"CIDRS=10.10.0.0/24,10.10.0.201/24,10.42.0.0/24,10.42.0.1/24,172.17.0.0/16,192.168.122.0/24,",
		"UFW=", "SWAP=1", "DISK_USED_PCT=95", "NTP_SYNC=yes", "DOCKER_RUNNING=0",
		"GPU_UUIDS=GPU-0c8e5309-4b52-2265-d5b9-e25a88c326f6,", "GPU_BUSY=",
	)
}

func TestEvaluateKoreaHostIsBlocked(t *testing.T) {
	p, _ := ParamsFor(clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting,
		GPUAllowList: []string{"GPU-0c8e5309-4b52-2265-d5b9-e25a88c326f6"}}, "gpu", true))
	fs := Evaluate(koreaFacts(), p)
	for _, want := range []string{"existing-kubernetes", "hostname-invalid", "disk-low"} {
		if !hasCode(fs, SeverityBlock, want) {
			t.Errorf("expected block %q, got %v", want, codes(fs, SeverityBlock))
		}
	}
	// A running k3s is never overridable.
	p.Acknowledged["existing-kubernetes"] = true
	p.Acknowledged["hostname-invalid"] = true
	p.Acknowledged["disk-low"] = true
	b := Blocking(fs, p)
	if len(b) != 2 || (b[0].Code != "existing-kubernetes" && b[1].Code != "existing-kubernetes") {
		t.Errorf("only disk-low may be acknowledged, still blocking: %v", b)
	}
	if !hasCode(fs, SeverityInfo, "swap-on") {
		t.Error("swap must be reported as left on")
	}
}

func TestEvaluateOtherBlocks(t *testing.T) {
	p, _ := ParamsFor(clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting}, "cpu", true))

	// VPN mode is rejected.
	pv := p
	pv.DisableVPN = false
	if !hasCode(Evaluate(hallym(), pv), SeverityBlock, "vpn-not-supported") {
		t.Error("PreserveExisting without disableVPN must block")
	}

	// Pod range overlapping a host network.
	f := hallym()
	f["CIDRS"] = "10.244.5.0/24,"
	if !hasCode(Evaluate(f, p), SeverityBlock, "cidr-overlap") {
		t.Error("a host network inside the pod range must block")
	}
	f["CIDRS"] = "10.0.0.0/8,"
	if !hasCode(Evaluate(f, p), SeverityBlock, "cidr-overlap") {
		t.Error("a host network containing the pod range must block")
	}

	// Port taken by something that is not Kubernetes.
	f = hallym()
	f["PORTS"] = "22,6443,"
	fs := Evaluate(f, p)
	if !hasCode(fs, SeverityBlock, "ports-in-use") {
		t.Error("a busy API server port must block")
	}

	// An existing admin.conf alone is enough.
	f = hallym()
	f["ADMIN_CONF"] = "yes"
	f["LEDGER"] = "yes"
	fs = Evaluate(f, p)
	if !hasCode(fs, SeverityBlock, "existing-kubernetes") || !strings.Contains(allMessages(fs), "ledger") {
		t.Errorf("existing Kubernetes with a ledger must block and mention the ledger: %v", fs)
	}
}

func allMessages(fs []Finding) string {
	var b strings.Builder
	for _, f := range fs {
		b.WriteString(f.Message)
	}
	return b.String()
}

func TestRunPreflight(t *testing.T) {
	p := hallymParams(gpu2, gpu3)
	f := hallym()
	f["KUBECTL_K3S"] = "no" // the leftover k3s kubectl was removed
	var sb strings.Builder
	for k, v := range f {
		sb.WriteString(k + "=" + v + "\n")
	}
	ran := ""
	findings, err := RunPreflight(func(script string) (string, error) { ran = script; return sb.String(), nil }, p)
	if err != nil || len(findings) == 0 {
		t.Fatalf("a clean host must pass: %v %v", err, findings)
	}
	if !strings.Contains(ran, "ss -Hltn") {
		t.Error("the preflight script was not the one passed to the runner")
	}

	p = hallymParams(gpu4)
	_, err = RunPreflight(func(string) (string, error) { return sb.String(), nil }, p)
	var blocked *BlockedError
	if !errors.As(err, &blocked) || !strings.Contains(err.Error(), "nothing was changed") {
		t.Errorf("a blocked host must return *BlockedError, got %v", err)
	}

	_, err = RunPreflight(func(string) (string, error) { return "", errors.New("ssh down") }, p)
	if err == nil || errors.As(err, &blocked) {
		t.Errorf("a failing runner must be a plain error, got %v", err)
	}
}

func bashSyntax(t *testing.T, name, script string) {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("%s: bash -n failed: %v\n%s", name, err, out)
	}
}

// forbidden are commands and paths no PreserveExisting script may contain.
var forbidden = []string{
	"killall", "autoremove", "--force-overwrite", "--allow-change-held-packages", "--allow-downgrades",
	"sysctl --system", "swapoff", "crio wipe", "rm -rf /etc/cdi", "rm -rf /var/lib/containers",
	"rm -rf /etc/containers", "nvidia-container-toolkit", "cdi generate", "dpkg --configure", "apt-get -y -f",
	"timedatectl set-timezone", "disable unattended-upgrades", "iptables -F", "ufw disable", "ufw reset",
	"ufw reload", "systemctl restart docker", "systemctl restart containerd", "systemctl stop docker",
}

func TestNoForbiddenCommandsInSafeScripts(t *testing.T) {
	p := hallymParams(gpu2)
	p.ManageFirewall = true
	scripts := map[string]string{
		"guard-init":  GuardInitStep(p),
		"guard-check": GuardCheckStep(p, "CRI-O Install"),
		"preflight":   PreflightScript(),
		"reset":       ResetScript(),
		"time":        TimeSyncCheckStep(),
	}
	for i, s := range CleanupSteps(p) {
		scripts["cleanup"+string(rune('0'+i))] = s
	}
	for i, s := range SystemSettingsSteps(p) {
		scripts["system"+string(rune('0'+i))] = s
	}
	for i, s := range NVIDIARuntimeHandlerSteps() {
		scripts["nvidia"+string(rune('0'+i))] = s
	}
	for name, s := range scripts {
		bashSyntax(t, name, s)
		for _, bad := range forbidden {
			if strings.Contains(s, bad) {
				t.Errorf("%s contains forbidden %q", name, bad)
			}
		}
	}
}

func TestRewriteSteps(t *testing.T) {
	in := []string{
		"sudo DEBIAN_FRONTEND=noninteractive apt-get install -y kubelet=1.34.2-* kubeadm=1.34.2-* kubectl=1.34.2-* --allow-change-held-packages --allow-downgrades",
		"sudo DEBIAN_FRONTEND=noninteractive apt-get install -y ca-certificates software-properties-common curl",
		"sudo env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=5 install -y nfs-common",
		"sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y skopeo",
		"sudo systemctl enable --now iscsid",
		"sudo systemctl enable kubelet",
		"sudo systemctl stop unattended-upgrades apt-daily.service apt-daily-upgrade.service 2>/dev/null || true",
		`grep -qxF '/srv/nfs/k8s *(rw,sync,no_subtree_check,no_root_squash)' /etc/exports || echo '/srv/nfs/k8s *(rw,sync,no_subtree_check,no_root_squash)' | sudo tee -a /etc/exports`,
	}
	clients := "10.10.0.201(rw,sync,no_subtree_check,no_root_squash) 10.244.0.0/16(rw,sync,no_subtree_check,no_root_squash)"
	out := RewriteSteps(in, clients)
	joined := strings.Join(out, "\n")
	if strings.Contains(joined, "apt-get install") || strings.Contains(joined, "apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=5 install -y nfs") {
		t.Error("a raw apt-get install survived the rewrite")
	}
	for _, bad := range []string{"--allow-change-held-packages", "--allow-downgrades", "*(rw", "systemctl enable kubelet", "stop unattended-upgrades"} {
		if strings.Contains(joined, bad) {
			t.Errorf("rewrite left %q", bad)
		}
	}
	for _, want := range []string{
		"cnlab_apt_install kubelet=1.34.2-* kubeadm=1.34.2-* kubectl=1.34.2-*",
		"cnlab_apt_install nfs-common", "cnlab_apt_install skopeo",
		"cnlab_enable_unit iscsid --now", "cnlab_enable_unit kubelet",
		"/srv/nfs/k8s " + clients,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("rewrite is missing %q", want)
		}
	}
	for i, s := range out {
		if strings.Contains(s, "cnlab_apt_install ") && !strings.Contains(s, "cnlab_apt_install() {") {
			t.Errorf("step %d uses the apt guard but does not define it", i)
		}
		bashSyntax(t, "rewritten step", s)
	}
}

// --- behaviour of the guards, run for real against stubbed system commands ---

// stubEnv returns a PATH directory with fake sudo/systemctl/apt-get/dpkg-query/
// docker, and the environment to run a script with them.
func stubEnv(t *testing.T) (dir string, env []string) {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	dir = t.TempDir()
	w := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	w("sudo", "while [ $# -gt 0 ]; do case \"$1\" in -n|-E|-H) shift;; *) break;; esac; done\nexec \"$@\"\n")
	w("systemctl", `case "$1" in
  cat) case " $FAKE_UNITS " in *" $2 "*) exit 0;; *) exit 1;; esac ;;
  is-active) echo active ;;
  show) case "$3" in MainPID) echo "$FAKE_PID";; *) echo "$FAKE_SINCE";; esac ;;
esac
`)
	w("apt-get", `case " $* " in
  *" -s "*) printf '%s\n' "$FAKE_PLAN"; exit "${FAKE_PLAN_RC:-0}" ;;
  *) echo "$*" >> "$FAKE_LOG" ;;
esac
`)
	w("dpkg-query", "printf 'bash\\ncoreutils\\n'\n")
	w("docker", "exit 0\n")
	log := filepath.Join(dir, "apt.log")
	env = append(os.Environ(),
		"PATH="+dir+":"+os.Getenv("PATH"),
		"FAKE_UNITS=docker.service", "FAKE_PID=100", "FAKE_SINCE=5000", "FAKE_LOG="+log,
	)
	return dir, env
}

func runScript(t *testing.T, env []string, script string) (string, int) {
	t.Helper()
	cmd := exec.Command("bash", "-c", "set -o pipefail\n"+script)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("cannot run script: %v", err)
		}
		code = ee.ExitCode()
	}
	return string(out), code
}

func withLedger(script, dir string) string { return strings.ReplaceAll(script, LedgerDir, dir) }

func TestAptGuardRefusesRemovalsAndUpgrades(t *testing.T) {
	dir, env := stubEnv(t)
	ledger := filepath.Join(dir, "ledger-dir")
	call := withLedger(AptGuardFunc(), ledger) + "cnlab_apt_install foo bar\n"

	cases := []struct {
		name, plan string
		rc         int
		wantRC     int
		wantOut    string
	}{
		{"new packages only", "Inst foo (1.0 Ubuntu:22.04/jammy [amd64])\nInst libbar (2.0 Ubuntu:22.04/jammy [amd64])\nConf foo (1.0)", 0, 0, ""},
		{"removal", "Remv containerd.io [1.7.25]\nInst foo (1.0 x [amd64])", 0, 86, "would remove packages"},
		{"purge", "Purg docker-ce [27.5.1]", 0, 86, "would remove packages"},
		{"upgrade", "Inst libc6 [2.35-0ubuntu3] (2.35-0ubuntu3.8 Ubuntu:22.04/jammy [amd64])\nInst foo (1.0 x [amd64])", 0, 86, "upgrade or downgrade"},
		{"unresolvable", "E: Unable to locate package foo", 100, 86, "cannot resolve"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := append([]string{}, env...)
			e = append(e, "FAKE_PLAN="+tc.plan, "FAKE_PLAN_RC="+strconv.Itoa(tc.rc))
			out, code := runScript(t, e, call)
			if code != tc.wantRC {
				t.Fatalf("exit %d, want %d\n%s", code, tc.wantRC, out)
			}
			if tc.wantOut != "" && !strings.Contains(out, tc.wantOut) {
				t.Errorf("output lacks %q:\n%s", tc.wantOut, out)
			}
		})
	}

	// The accepted plan installed with --no-upgrade and ledgered both packages.
	e := append([]string{}, env...)
	e = append(e, "FAKE_PLAN=Inst foo (1.0 x [amd64])\nInst libbar (2.0 x [amd64])", "FAKE_PLAN_RC=0")
	if _, code := runScript(t, e, call); code != 0 {
		t.Fatal("clean plan must install")
	}
	log, _ := os.ReadFile(filepath.Join(dir, "apt.log"))
	if !strings.Contains(string(log), "--no-upgrade") || !strings.Contains(string(log), "foo bar") {
		t.Errorf("unexpected apt-get call: %q", log)
	}
	led, _ := os.ReadFile(filepath.Join(ledger, "ledger"))
	if !strings.Contains(string(led), "pkg foo") || !strings.Contains(string(led), "pkg libbar") {
		t.Errorf("the packages the plan added must be in the ledger: %q", led)
	}
}

func TestGuardDetectsDrift(t *testing.T) {
	dir, env := stubEnv(t)
	ledger := filepath.Join(dir, "ledger-dir")
	protected := filepath.Join(dir, "daemon.json")
	if err := os.WriteFile(protected, []byte(`{"runtimes":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	p := Params{Services: []string{"docker.service", "absent.service"}, Files: []string{protected, filepath.Join(dir, "glob-*.conf")}}

	run := func(env []string, script string) (string, int) { return runScript(t, env, withLedger(script, ledger)) }

	if out, code := run(env, GuardInitStep(p)); code != 0 {
		t.Fatalf("init failed (%d): %s", code, out)
	}
	snap, _ := os.ReadFile(filepath.Join(ledger, "baseline.snap"))
	if !strings.Contains(string(snap), "UNIT docker.service active=active pid=100 since=5000") ||
		strings.Contains(string(snap), "absent.service") || !strings.Contains(string(snap), "FILE "+protected) {
		t.Fatalf("unexpected baseline:\n%s", snap)
	}
	// A second init must not overwrite the baseline.
	if out, _ := run(append(env, "FAKE_PID=999"), GuardInitStep(p)); !strings.Contains(out, "already present") {
		t.Errorf("init must keep an existing baseline: %s", out)
	}

	check := GuardCheckStep(p, "CRI-O Install")
	if out, code := run(env, check); code != 0 || !strings.Contains(out, "unchanged") {
		t.Fatalf("unchanged host must pass (%d): %s", code, out)
	}
	// A new file matching a protected glob is not drift.
	if err := os.WriteFile(filepath.Join(dir, "glob-new.conf"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, code := run(env, check); code != 0 {
		t.Fatalf("a newly created file must not be drift (%d): %s", code, out)
	}

	// Docker restarted: same unit, new PID and start time.
	out, code := run(append(env, "FAKE_PID=101", "FAKE_SINCE=9000"), check)
	if code != 87 || !strings.Contains(out, DriftMarker) || !strings.Contains(out, "docker.service") {
		t.Fatalf("a restarted service must be drift (exit 87), got %d:\n%s", code, out)
	}

	// A protected file changed.
	if err := os.WriteFile(protected, []byte(`{"runtimes":{"nvidia":{}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code = run(env, check)
	if code != 87 || !strings.Contains(out, protected) {
		t.Fatalf("a modified protected file must be drift, got %d:\n%s", code, out)
	}

	// A protected file removed.
	if err := os.Remove(protected); err != nil {
		t.Fatal(err)
	}
	if _, code = run(env, check); code != 87 {
		t.Fatalf("a removed protected file must be drift, got %d", code)
	}
}

func TestSystemSettingsOnlyRaisesLimits(t *testing.T) {
	steps := SystemSettingsSteps(hallymParams(gpu2))
	joined := strings.Join(steps, "\n")
	for _, want := range []string{"raise fs.inotify.max_user_instances 8192", "raise fs.inotify.max_user_watches 1048576", "sysctl -w net.bridge.bridge-nf-call-iptables=1"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(joined, "/etc/fstab") || strings.Contains(joined, "ufw") {
		t.Error("system settings must not touch fstab, and must not add firewall rules unless asked")
	}
	p := hallymParams(gpu2)
	p.ManageFirewall = true
	fw := strings.Join(SystemSettingsSteps(p), "\n")
	for _, want := range []string{
		"ufw allow from 10.244.0.0/16 to any port 6443 proto tcp comment 'cnlab-provisioner'",
		"ufw route allow from 10.244.0.0/16 comment 'cnlab-provisioner'",
	} {
		if !strings.Contains(fw, want) {
			t.Errorf("firewall step lacks %q", want)
		}
	}
	if strings.Contains(fw, "route allow to") || strings.Contains(fw, "delete") {
		t.Error("the operator must never allow routing TO the pod range (it would expose every NodePort) or delete rules while provisioning")
	}
}

func TestNVIDIARuntimeHandlerNeverTouchesExistingToolkit(t *testing.T) {
	dir, env := stubEnv(t)
	toolkit := filepath.Join(dir, "toolkit")
	if err := os.MkdirAll(toolkit, 0o755); err != nil {
		t.Fatal(err)
	}
	steps := NVIDIARuntimeHandlerSteps()
	script := strings.ReplaceAll(steps[1], "/usr/local/nvidia/toolkit", toolkit)

	// The directory exists but has no legacy binary: refuse, create nothing.
	out, code := runScript(t, env, script)
	if code == 0 || !strings.Contains(out, "refusing to create files there") {
		t.Fatalf("must refuse to write into an existing toolkit dir (%d): %s", code, out)
	}
	if entries, _ := os.ReadDir(toolkit); len(entries) != 0 {
		t.Errorf("the existing toolkit directory was modified: %v", entries)
	}

	// With the real binary present nothing is touched either.
	bin := filepath.Join(toolkit, "nvidia-container-runtime.legacy")
	if err := os.WriteFile(bin, []byte("real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, code = runScript(t, env, script); code != 0 {
		t.Fatal("an existing binary must be accepted")
	}
	if b, _ := os.ReadFile(bin); string(b) != "real" {
		t.Error("the existing nvidia-container-runtime.legacy was overwritten")
	}
}

// A host that has no NVIDIA toolkit directory at all (nothing for Docker to point at) gets the placeholder the
// standard install writes, and the CRI-O handler drop-in points at it.
func TestNVIDIARuntimeHandlerCreatesPlaceholderOnlyWithoutToolkitDir(t *testing.T) {
	dir, env := stubEnv(t)
	toolkit := filepath.Join(dir, "no-toolkit-here")
	steps := NVIDIARuntimeHandlerSteps()
	script := strings.ReplaceAll(steps[1], "/usr/local/nvidia/toolkit", toolkit)
	if out, code := runScript(t, env, script); code != 0 {
		t.Fatalf("a host without a toolkit directory must get the placeholder (%d): %s", code, out)
	}
	b, err := os.ReadFile(filepath.Join(toolkit, "nvidia-container-runtime.legacy"))
	if err != nil || !strings.Contains(string(b), "not installed yet") {
		t.Fatalf("placeholder missing or wrong: %v %q", err, b)
	}
	// Run again: the placeholder now exists and must be left alone.
	if _, code := runScript(t, env, script); code != 0 {
		t.Fatal("a second run must accept the placeholder")
	}
}

func TestEvaluateExistingConfigFiles(t *testing.T) {
	p := hallymParams(gpu2)
	f := hallym()
	f["KUBECTL_K3S"] = "no"
	f["EXISTING_PATHS"] = "/etc/apt/sources.list.d/kubernetes.list,/etc/default/kubelet,"
	fs := Evaluate(f, p)
	if !hasCode(fs, SeverityBlock, "existing-config-files") || !strings.Contains(allMessages(fs), "/etc/default/kubelet") {
		t.Fatalf("files the standard steps overwrite must block: %v", fs)
	}
	p.Acknowledged["existing-config-files"] = true
	if b := Blocking(fs, p); len(b) != 0 {
		t.Errorf("existing-config-files can be acknowledged, still blocking: %v", b)
	}
	// Files of our own earlier run (the ledger exists) are not a conflict.
	f["LEDGER"] = "yes"
	if hasCode(Evaluate(f, hallymParams(gpu2)), SeverityBlock, "existing-config-files") {
		t.Error("files left by the provisioner's own earlier run must not block")
	}
}

// TestPreflightScriptRunsReadOnly executes the real preflight script on the
// machine running the tests (it only reads) and checks that every fact the
// evaluation needs is printed, whatever tools this machine has.
func TestPreflightScriptRunsReadOnly(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	out, err := exec.Command("bash", "-c", PreflightScript()).CombinedOutput()
	if err != nil {
		t.Fatalf("preflight script failed: %v\n%s", err, out)
	}
	f := ParseFacts(string(out))
	for _, key := range []string{
		"HOSTNAME", "UNIT_kubelet", "UNIT_k3s", "ADMIN_CONF", "KUBELET_CONF", "K3S_STATE", "CRIO_STATE", "CONTAINERS_STORAGE",
		"LEDGER", "KUBECTL_K3S", "RUNC_PRESENT", "RUNC_OWNER", "EXISTING_PATHS", "PORTS", "CIDRS", "UFW", "SWAP", "DISK_USED_PCT", "NTP_SYNC", "DOCKER_RUNNING", "GPU_UUIDS", "GPU_BUSY",
	} {
		if _, ok := f[key]; !ok {
			t.Errorf("the preflight did not print %s:\n%s", key, out)
		}
	}
	if f["HOSTNAME"] == "" {
		t.Error("empty hostname")
	}
	// It must be evaluable without panicking, for a CPU node.
	p, _ := ParamsFor(clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting}, "cpu", true))
	_ = Evaluate(f, p)
}

// TestSampleMatchesTheTypes decodes the sample strictly, so a renamed or removed
// field cannot leave a broken example behind.
func TestSampleMatchesTheTypes(t *testing.T) {
	raw, err := os.ReadFile("../../config/samples/infra_v1_remotecluster_preserve_existing.yaml")
	if err != nil {
		t.Fatal(err)
	}
	first, _, _ := strings.Cut(string(raw), "\n---\n")
	var c infrav1.RemoteCluster
	if err := yaml.UnmarshalStrict([]byte(first), &c); err != nil {
		t.Fatalf("the sample does not match the API types: %v", err)
	}
	if !Enabled(&c) || !c.Spec.DisableVPN {
		t.Fatalf("the sample must enable PreserveExisting with disableVPN: %+v", c.Spec.Safety)
	}
	p, err := ParamsFor(&c)
	if err != nil {
		t.Fatalf("the sample's safety block is invalid: %v", err)
	}
	if len(p.GPUAllowList) != 2 || !p.GPU {
		t.Errorf("unexpected params: %+v", p)
	}
}

// TestDumpPreflightScript writes the preflight script to $DUMP_PREFLIGHT so it
// can be run by hand on a rehearsal VM (it only reads). Skipped otherwise.
func TestDumpPreflightScript(t *testing.T) {
	path := os.Getenv("DUMP_PREFLIGHT")
	if path == "" {
		t.Skip("set DUMP_PREFLIGHT=<file> to write the preflight script")
	}
	if err := os.WriteFile(path, []byte(PreflightScript()), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestOverlapIsReportedOncePerRange(t *testing.T) {
	p := hallymParams(gpu2)
	f := hallym()
	f["KUBECTL_K3S"] = "no"
	f["CIDRS"] = "10.244.0.0/24,10.244.1.0/24,10.244.2.0/24,10.244.3.0/24,10.244.4.0/24,10.244.5.0/24,10.96.0.0/12,"
	n := 0
	var msg string
	for _, fnd := range Evaluate(f, p) {
		if fnd.Code == "cidr-overlap" {
			n++
			if strings.Contains(fnd.Message, "pod range") {
				msg = fnd.Message
			}
		}
	}
	if n != 2 || !strings.Contains(msg, "6 host route") || !strings.Contains(msg, "(+2 more)") {
		t.Errorf("want one pod finding (6 routes, +2 more) and one service finding, got %d findings, pod message %q", n, msg)
	}
}

func TestEvaluateRuntimeRuncCollision(t *testing.T) {
	f := hallym()
	f["KUBECTL_K3S"] = "no"
	f["RUNC_PRESENT"] = "yes"
	f["RUNC_OWNER"] = "containerd.io"

	p := hallymParams(gpu2)
	fs := Evaluate(f, p)
	if !hasCode(fs, SeverityBlock, "runtime-runc-collision") || !strings.Contains(allMessages(fs), "containerd.io") || !strings.Contains(allMessages(fs), "runtimeExcludePaths") {
		t.Fatalf("a runc owned by another package must block and name the remedy: %v", fs)
	}
	// The remedy is the exclusion, not an acknowledgement.
	p.Acknowledged["runtime-runc-collision"] = true
	if !hasCode(fs, SeverityBlock, "runtime-runc-collision") || len(Blocking(fs, p)) != 1 {
		t.Error("runtime-runc-collision must not be acknowledgeable")
	}
	c := clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting, GPUAllowList: []string{gpu2}, RuntimeExcludePaths: []string{"/usr/bin/runc"}}, "gpu", true)
	pe, err := ParamsFor(c)
	if err != nil {
		t.Fatal(err)
	}
	if hasCode(Evaluate(f, pe), SeverityBlock, "runtime-runc-collision") {
		t.Error("excluding /usr/bin/runc must clear the finding")
	}
	for _, ok := range []map[string]string{
		{"RUNC_PRESENT": "no"},
		{"RUNC_PRESENT": "yes", "RUNC_OWNER": "cnlab-runtime"},
		{"RUNC_PRESENT": "yes", "RUNC_OWNER": "containerd.io", "LEDGER": "yes"},
	} {
		g := hallym()
		g["KUBECTL_K3S"] = "no"
		for k, v := range ok {
			g[k] = v
		}
		if hasCode(Evaluate(g, hallymParams(gpu2)), SeverityBlock, "runtime-runc-collision") {
			t.Errorf("must not block for %v", ok)
		}
	}
	// A runc nobody owns is just as much a collision.
	f["RUNC_OWNER"] = ""
	if !strings.Contains(allMessages(Evaluate(f, hallymParams(gpu2))), "no package") {
		t.Error("an unowned runc must be reported as such")
	}
}

func TestRuntimeExcludePathsAreValidated(t *testing.T) {
	for _, bad := range []string{"usr/bin/runc", "/usr/bin/runc; rm -rf /", "/usr/../etc/passwd", "/usr/bin/", "/a b"} {
		c := clusterWith(&infrav1.SafetyConfig{Mode: ModePreserveExisting, RuntimeExcludePaths: []string{bad}}, "cpu", true)
		if _, err := ParamsFor(c); err == nil {
			t.Errorf("%q must be rejected", bad)
		}
	}
}

func TestBlockedErrorKeepsEveryCodeVisibleInABoundedMessage(t *testing.T) {
	long := strings.Repeat("x", 400)
	e := &BlockedError{Findings: []Finding{
		{Code: "kubectl-shadowed", Severity: SeverityBlock, Message: long},
		{Code: "runtime-runc-collision", Severity: SeverityBlock, Message: long},
		{Code: "gpu-allowlist-busy", Severity: SeverityBlock, Message: long},
	}}
	msg := e.Error()
	head := msg
	if len(head) > 200 {
		head = head[:200]
	}
	for _, code := range []string{"kubectl-shadowed", "runtime-runc-collision", "gpu-allowlist-busy"} {
		if !strings.Contains(head, code) {
			t.Errorf("%s is not in the first 200 bytes of the message: %q", code, head)
		}
	}
	if len(msg) > 900 {
		t.Errorf("the message must stay compact, got %d bytes", len(msg))
	}
	if !strings.Contains(msg, "preflight blocked provisioning") || !strings.Contains(msg, "nothing was changed") {
		t.Error("the phrases that tooling and tests rely on must stay")
	}
}
