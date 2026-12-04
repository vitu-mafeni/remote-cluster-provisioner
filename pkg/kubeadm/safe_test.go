package kubeadm

import (
	"errors"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/internal/e2esandbox"
	pkgruntime "dcn.ssu.ac.kr/infra/pkg/runtime"
	"dcn.ssu.ac.kr/infra/pkg/safety"
)

var errCaptured = errors.New("phases captured")

const testGPUUUID = "GPU-fef857c4-cf76-4baf-97b3-fa5de012ef80"

func testCluster(nodeType, hw string, safe bool) *infrav1.RemoteCluster {
	c := &infrav1.RemoteCluster{}
	c.Spec.ClusterName = "one-box"
	c.Spec.Host = "192.0.2.10"
	c.Spec.DisableVPN = true
	c.Spec.NodeInfo = infrav1.NodeInfo{
		NodeType: nodeType, HardwareType: hw,
		SoftwareConfig: infrav1.SoftwareConfig{KubernetesVersion: "v1.34.2", SchedulerType: "volcano"},
	}
	if safe {
		c.Spec.Safety = &infrav1.SafetyConfig{Mode: safety.ModePreserveExisting, GPUAllowList: []string{testGPUUUID}, RuntimeExcludePaths: []string{"/usr/bin/runc"}}
	}
	return c
}

// captureCP returns the phases InitializeControlPlane is about to run. It
// resumes at phase 1, so the read-only preflight is skipped and nothing but the
// node-IP lookup of the fake node runs.
func captureCP(t *testing.T, c *infrav1.RemoteCluster) []ProvisionPhase {
	t.Helper()
	g := newGuardEnv(t)
	var got []ProvisionPhase
	phaseHookForTest = func(p []ProvisionPhase) error { got = p; return errCaptured }
	t.Cleanup(func() { phaseHookForTest = nil })
	if _, err := InitializeControlPlane(g.client, c, 1, nil, pkgruntime.Config{}); !errors.Is(err, errCaptured) {
		t.Fatalf("InitializeControlPlane: %v", err)
	}
	return got
}

func captureWorker(t *testing.T, c *infrav1.RemoteCluster) []ProvisionPhase {
	t.Helper()
	g := newGuardEnv(t)
	parent := testCluster("control-plane", "cpu", false)
	var got []ProvisionPhase
	phaseHookForTest = func(p []ProvisionPhase) error { got = p; return errCaptured }
	t.Cleanup(func() { phaseHookForTest = nil })
	if err, _ := JoinWorkerNode(g.client, g.client, c, testJoinCmd, parent, 1, nil, pkgruntime.Config{}); !errors.Is(err, errCaptured) {
		t.Fatalf("JoinWorkerNode: %v", err)
	}
	return got
}

func phaseNames(ps []ProvisionPhase) []string {
	var out []string
	for _, p := range ps {
		out = append(out, p.Name)
	}
	return out
}

func allSteps(ps []ProvisionPhase) string {
	var b strings.Builder
	for _, p := range ps {
		for _, s := range p.Steps {
			b.WriteString(s)
			b.WriteString("\n")
		}
	}
	return b.String()
}

func phaseText(t *testing.T, ps []ProvisionPhase, name string) string {
	t.Helper()
	for _, p := range ps {
		if p.Name == name {
			return strings.Join(p.Steps, "\n")
		}
	}
	t.Fatalf("no phase %q in %v", name, phaseNames(ps))
	return ""
}

// forbiddenInSafe are commands no PreserveExisting phase may run.
var forbiddenInSafe = []string{
	"killall", "autoremove", "--force-overwrite", "--allow-change-held-packages", "--allow-downgrades",
	"sysctl --system", "swapoff", "crio wipe", "rm -rf /var/lib/crio", "rm -rf /etc/cdi",
	"rm -rf /var/lib/containers", "rm -rf /etc/containers", "unattended-upgrades", "timedatectl set-timezone",
	"chrony", "dpkg --configure", "dpkg --remove", "apt-get -y -f", "cdi generate", "nvidia-container-toolkit",
	"iptables -F", "ufw disable", "ufw reload", "*(rw,",
}

var aptRE = regexp.MustCompile(`apt-get(?: +-o +\S+)*(?: +-s)? +install`)

func TestSafeControlPlanePhases(t *testing.T) {
	std := captureCP(t, testCluster("control-plane", "cpu", false))
	safe := captureCP(t, testCluster("control-plane", "cpu", true))

	// The phase indices are stored as resume progress: they must not move.
	if strings.Join(phaseNames(std), "|") != strings.Join(phaseNames(safe), "|") {
		t.Fatalf("phase names differ:\n standard %v\n safe     %v", phaseNames(std), phaseNames(safe))
	}

	// The standard flow does contain what the safe flow must never run.
	stdText := allSteps(std)
	for _, want := range []string{"killall -9 crio conmon crun", "kubeadm reset -f", "sysctl --system", "swapoff -a", "--force-overwrite", "*(rw,sync"} {
		if !strings.Contains(stdText, want) {
			t.Errorf("sanity: the standard flow no longer contains %q, update the forbidden list", want)
		}
	}

	text := allSteps(safe)
	for _, bad := range forbiddenInSafe {
		if strings.Contains(text, bad) {
			t.Errorf("PreserveExisting control-plane flow contains forbidden %q", bad)
		}
	}
	if strings.Contains(text, "kubeadm reset") {
		t.Error("PreserveExisting must never reset an existing kubeadm state")
	}
	for _, loc := range aptRE.FindAllStringIndex(text, -1) {
		tail := text[loc[1]:min(loc[1]+80, len(text))]
		if !strings.Contains(tail, "--no-upgrade") {
			t.Errorf("an apt install bypasses the plan guard: %q", text[loc[0]:min(loc[1]+60, len(text))])
		}
	}

	// NFS is exported to the node and the pod range only.
	nfs := phaseText(t, safe, "NFS Server")
	if !strings.Contains(nfs, "is already configured on this host") {
		t.Error("the checkpoint-storage mount must not replace an existing fstab line of that mount point")
	}
	for _, want := range []string{
		"192.0.2.10(rw,sync,no_subtree_check,no_root_squash) 10.244.0.0/16(rw,sync,no_subtree_check,no_root_squash)",
		`cnlab_ledger "export $line"`, `cnlab_ledger "fstab /shared-pvc/checkpoint-storage"`,
	} {
		if !strings.Contains(nfs, want) {
			t.Errorf("NFS phase lacks %q", want)
		}
	}

	// kubelet tolerates swap instead of the provisioner turning it off.
	init := phaseText(t, safe, "kubeadm Init")
	if !strings.Contains(init, "failSwapOn: false") || !strings.Contains(init, "--ignore-preflight-errors=Swap") {
		t.Error("kubeadm init must run with failSwapOn=false and the Swap preflight ignored")
	}
	if !strings.Contains(init, "left untouched") && !strings.Contains(init, "not NTP-synchronized") {
		t.Error("the time-sync step must only check the host clock")
	}

	// The runtime install refuses collisions instead of overwriting.
	if crio := phaseText(t, safe, "CRI-O Install"); !strings.Contains(crio, "SAFETY-COLLISION") {
		t.Error("the CRI-O install must refuse file collisions")
	} else if !strings.Contains(crio, "CNLAB_EXCLUDES=' /usr/bin/runc '") {
		t.Error("spec.safety.runtimeExcludePaths must reach the runtime install")
	}
	if start := phaseText(t, safe, "CRI-O Start"); !strings.Contains(start, "cnlab_enable_unit crio") || strings.Contains(start, "rm -rf") {
		t.Errorf("CRI-O start must not wipe anything:\n%s", start)
	}
	if cl := phaseText(t, safe, "Cleanup"); !strings.Contains(cl, "baseline.snap") || strings.Contains(cl, "kubeadm") {
		t.Errorf("the first phase must capture the baseline and do nothing else:\n%s", cl)
	}

	if _, err := exec.LookPath("bash"); err == nil {
		for _, p := range safe {
			for i, s := range p.Steps {
				cmd := exec.Command("bash", "-n")
				cmd.Stdin = strings.NewReader(s)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Errorf("phase %q step %d: bash -n failed: %v\n%s", p.Name, i, err, out)
				}
			}
		}
	}
}

func TestSafeControlPlaneGPUNodeIsNotExposed(t *testing.T) {
	std := captureCP(t, testCluster("control-plane", "gpu", false))
	safe := captureCP(t, testCluster("control-plane", "gpu", true))
	if !strings.Contains(phaseText(t, std, "Post-Init"), " gpu=on ") {
		t.Fatal("sanity: the standard GPU control plane is labelled gpu=on")
	}
	post := phaseText(t, safe, "Post-Init")
	if strings.Contains(post, "gpu=on") {
		t.Errorf("gpu=on starts the GPU device plugin on every GPU of the host; it must not be set:\n%s", post)
	}
	for _, want := range []string{"infra.dcn.ssu.ac.kr/gpu-allowlist=" + testGPUUUID, "infra.dcn.ssu.ac.kr/gpu-exposure=pending"} {
		if !strings.Contains(post, want) {
			t.Errorf("Post-Init lacks %q:\n%s", want, post)
		}
	}
}

func TestSafeWorkerPhases(t *testing.T) {
	std := captureWorker(t, testCluster("worker", "gpu", false))
	safe := captureWorker(t, testCluster("worker", "gpu", true))
	if strings.Join(phaseNames(std), "|") != strings.Join(phaseNames(safe), "|") {
		t.Fatalf("phase names differ:\n standard %v\n safe     %v", phaseNames(std), phaseNames(safe))
	}
	text := allSteps(safe)
	for _, bad := range forbiddenInSafe {
		if strings.Contains(text, bad) {
			t.Errorf("PreserveExisting worker flow contains forbidden %q", bad)
		}
	}
	for _, loc := range aptRE.FindAllStringIndex(text, -1) {
		tail := text[loc[1]:min(loc[1]+80, len(text))]
		if !strings.Contains(tail, "--no-upgrade") {
			t.Errorf("an apt install bypasses the plan guard: %q", text[loc[0]:min(loc[1]+60, len(text))])
		}
	}
	gpu := phaseText(t, safe, "GPU CDI")
	if !strings.Contains(gpu, "SAFETY-REFUSED") || !strings.Contains(gpu, "refusing to create files there") {
		t.Errorf("the nvidia-legacy handler must refuse to write into an existing toolkit directory:\n%s", gpu)
	}
	if join := phaseText(t, safe, "kubeadm Join"); strings.Contains(join, "timedatectl set-timezone") || strings.Contains(join, "chrony") {
		t.Error("the join phase must not reconfigure time synchronization")
	}
}

func TestClassifySafetyError(t *testing.T) {
	base := errors.New("step failed")
	var drift *safety.DriftError
	if err := classifySafetyError("CRI-O Install", "x\nSAFETY-DRIFT: protected host state changed\nUNIT docker.service active=active pid=1 since=2\n", base); !errors.As(err, &drift) ||
		!strings.Contains(err.Error(), "docker.service") {
		t.Errorf("drift output must become *DriftError with the changed lines, got %v", err)
	}
	var refused *safety.RefusedError
	for _, out := range []string{"SAFETY-APT: refusing to install x", "SAFETY-COLLISION: /usr/bin/runc already exists", "SAFETY-REFUSED: toolkit"} {
		if err := classifySafetyError("p", out, base); !errors.As(err, &refused) {
			t.Errorf("%q must become *RefusedError, got %v", out, err)
		}
	}
	if err := classifySafetyError("p", "SAFETY: baseline captured\nnetwork is down", base); err != base {
		t.Errorf("an ordinary failure must stay an ordinary error, got %v", err)
	}
}

func TestPreserveCNIFlagIsIdempotent(t *testing.T) {
	in := []string{`tar -xzf x.tgz -C "$CNI_BIN" --no-same-owner`, `tar -xzf x.tgz --no-same-owner --skip-old-files`}
	out := preserveCNIFlag(preserveCNIFlag(in))
	for _, s := range out {
		if strings.Count(s, "--skip-old-files") != 1 {
			t.Errorf("want exactly one --skip-old-files: %q", s)
		}
	}
}

// --- end to end, inside the disposable container sandbox ---

const e2eSystemctl = `echo "systemctl $*" >> "$FAKE_LOG/calls.log"
cmd="$1"; shift
now=0; units=()
for a in "$@"; do
  case "$a" in --now) now=1 ;; -*) ;; *) units+=("${a%.service}") ;; esac
done
case "$cmd" in
  is-active) [ -e "$FAKE_LOG/active.${units[0]}" ]; exit ;;
  is-enabled) [ -e "$FAKE_LOG/enabled.${units[0]}" ]; exit ;;
  enable) for u in "${units[@]}"; do : > "$FAKE_LOG/enabled.$u"; [ "$now" = 1 ] && : > "$FAKE_LOG/active.$u"; done ;;
  disable) for u in "${units[@]}"; do rm -f "$FAKE_LOG/enabled.$u"; [ "$now" = 1 ] && rm -f "$FAKE_LOG/active.$u"; done ;;
  start|restart) for u in "${units[@]}"; do : > "$FAKE_LOG/active.$u"; done ;;
  stop) for u in "${units[@]}"; do rm -f "$FAKE_LOG/active.$u"; done ;;
esac
exit 0
`

const e2eSetup = `mkdir -p /etc/docker /etc/ufw /etc/cdi /etc/containers /var/lib/containers/storage /usr/local/nvidia/toolkit
echo '{"runtimes":{}}' > /etc/docker/daemon.json
echo before > /etc/ufw/before.rules
echo spec > /etc/cdi/nvidia.yaml
echo '{"default":[]}' > /etc/containers/policy.json
echo image > /var/lib/containers/storage/keep
printf '#!/bin/sh\n' > /usr/local/nvidia/toolkit/nvidia-container-runtime
chmod +x /usr/local/nvidia/toolkit/nvidia-container-runtime
printf '/data 10.1.0.0/24(ro,sync)\n' > /etc/exports
printf 'UUID=abc / ext4 defaults 0 1\n' > /etc/fstab
sha256sum /etc/docker/daemon.json /etc/cdi/nvidia.yaml /etc/containers/policy.json /etc/ufw/before.rules /usr/local/nvidia/toolkit/nvidia-container-runtime > /work/out/protected.before
`

func e2eStubs() map[string]string {
	return map[string]string{
		"systemctl": e2eSystemctl,
		"sysctl": `echo "sysctl $*" >> "$FAKE_LOG/calls.log"
if [ "$1" = -n ]; then echo "${FAKE_SYSCTL_VAL:-128}"; fi
exit 0
`,
		"exportfs": `echo "exportfs $*" >> "$FAKE_LOG/calls.log"` + "\n",
		"skopeo":   "mkdir -p /tmp/eg-kernelspecs-img\n",
		"jq":       "exit 0\n",
		"ufw":      "exit 0\n",
		"lsmod":    "exit 0\n",
	}
}

// TestE2E_PreserveExisting_ProvisionThenReset runs the REAL safe Cleanup, NFS
// Server and System Settings phases (with the drift guard after each) and then
// the REAL PreserveExisting teardown in a disposable container that looks like a
// host with its own Docker/CDI/containers configuration, exports and fstab.
func TestE2E_PreserveExisting_ProvisionThenReset(t *testing.T) {
	c := testCluster("control-plane", "cpu", true)
	phases := captureCP(t, c)
	sp, err := safety.ParamsFor(c)
	if err != nil {
		t.Fatal(err)
	}
	var steps []string
	for _, p := range phases[:3] { // Cleanup, NFS Server, System Settings
		steps = append(steps, p.Steps...)
		steps = append(steps, safety.GuardCheckStep(sp, p.Name))
	}
	script := stepsScript(steps) + `
cp /etc/exports $OUT/exports.mid
cp /etc/fstab $OUT/fstab.mid
cp /var/lib/cnlab-provisioner/ledger $OUT/ledger.mid
ls /var/lib/cnlab-provisioner > $OUT/dir.mid
` + stepsScript([]string{safety.ResetScript()}) + `
cp /etc/exports $OUT/exports.after
cp /etc/fstab $OUT/fstab.after
sha256sum /etc/docker/daemon.json /etc/cdi/nvidia.yaml /etc/containers/policy.json /etc/ufw/before.rules /usr/local/nvidia/toolkit/nvidia-container-runtime > $OUT/protected.after
[ -d /var/lib/cnlab-provisioner ] && echo present > $OUT/ledgerdir.after || echo gone > $OUT/ledgerdir.after
ls /var/lib/containers/storage > $OUT/storage.after
`
	r := e2esandbox.Run(t, e2esandbox.Options{Script: script, Setup: e2eSetup, Stubs: e2eStubs()})
	if r.ExitCode != 0 {
		t.Fatalf("PreserveExisting provisioning + teardown failed:\n%s", r.Dump())
	}

	calls := r.Calls()
	// The teardown starts with kubeadm reset of the cluster the provisioner itself built;
	// provisioning (everything before it) must never reset anything.
	cut := strings.Index(calls, "kubeadm reset")
	if cut < 0 {
		t.Fatalf("the teardown did not run:\n%s", calls)
	}
	for _, bad := range []string{"swapoff", "sysctl --system", "systemctl stop unattended", "systemctl disable unattended", "killall", "timedatectl", "chrony", "kubeadm reset"} {
		if strings.Contains(calls[:cut], bad) {
			t.Errorf("a forbidden command ran while provisioning: %q\n%s", bad, calls[:cut])
		}
	}
	for _, bad := range []string{"swapoff", "sysctl --system", "killall", "apt-get purge", "autoremove"} {
		if strings.Contains(calls[cut:], bad) {
			t.Errorf("the teardown ran a forbidden command: %q\n%s", bad, calls[cut:])
		}
	}
	if !strings.Contains(calls, "sysctl -w fs.inotify.max_user_instances=8192") || !strings.Contains(calls, "sysctl -w net.bridge.bridge-nf-call-iptables=1") {
		t.Errorf("the sysctls were not applied with sysctl -w:\n%s", calls)
	}

	exportsMid := r.File("exports.mid")
	if !strings.Contains(exportsMid, "/data 10.1.0.0/24(ro,sync)") {
		t.Errorf("the host's own export was lost:\n%s", exportsMid)
	}
	if !strings.Contains(exportsMid, "/srv/nfs/k8s 192.0.2.10(rw,sync,no_subtree_check,no_root_squash) 10.244.0.0/16(rw,sync,no_subtree_check,no_root_squash)") || strings.Contains(exportsMid, "*(") {
		t.Errorf("exports must be restricted to the node and the pod range:\n%s", exportsMid)
	}
	if !strings.Contains(r.File("fstab.mid"), "UUID=abc / ext4 defaults 0 1") || !strings.Contains(r.File("fstab.mid"), "/shared-pvc/checkpoint-storage") {
		t.Errorf("fstab must keep the host's line and gain the checkpoint mount:\n%s", r.File("fstab.mid"))
	}
	ledger := r.File("ledger.mid")
	for _, want := range []string{"export /srv/nfs/k8s 192.0.2.10(", "export /usr/local/share/jupyter/kernels ", "fstab /shared-pvc/checkpoint-storage", "unit nfs-kernel-server"} {
		if !strings.Contains(ledger, want) {
			t.Errorf("the ledger lacks %q:\n%s", want, ledger)
		}
	}

	// After the teardown only what the provisioner added is gone.
	if got := r.File("exports.after"); got != "/data 10.1.0.0/24(ro,sync)\n" {
		t.Errorf("teardown must restore /etc/exports exactly, got %q", got)
	}
	if got := r.File("fstab.after"); got != "UUID=abc / ext4 defaults 0 1\n" {
		t.Errorf("teardown must restore /etc/fstab exactly, got %q", got)
	}
	if before, after := r.File("protected.before"), r.File("protected.after"); before == "" || before != after {
		t.Errorf("protected files changed:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if strings.TrimSpace(r.File("ledgerdir.after")) != "gone" {
		t.Error("the ledger directory must be removed by the teardown")
	}
	if strings.TrimSpace(r.File("storage.after")) != "keep" {
		t.Errorf("/var/lib/containers/storage must be left alone, got %q", r.File("storage.after"))
	}
	if !strings.Contains(r.Calls(), "systemctl disable --now nfs-kernel-server") {
		t.Errorf("the teardown must disable the units the provisioner enabled:\n%s", r.Calls())
	}
}

// TestE2E_PreserveExisting_DriftStopsProvisioning proves the guard against a
// real change of a protected file between two phases.
func TestE2E_PreserveExisting_DriftStopsProvisioning(t *testing.T) {
	c := testCluster("control-plane", "cpu", true)
	sp, _ := safety.ParamsFor(c)
	script := stepsScript([]string{
		safety.GuardInitStep(sp),
		safety.GuardCheckStep(sp, "first"),
		`echo '{"runtimes":{"nvidia":{}}}' > /etc/docker/daemon.json`, // what a runtime configure would do
		safety.GuardCheckStep(sp, "second"),
		`echo should-not-run > $OUT/ran.after`,
	})
	r := e2esandbox.Run(t, e2esandbox.Options{Script: script, Setup: e2eSetup, Stubs: e2eStubs()})
	if r.ExitCode != 87 || !strings.Contains(r.Log, safety.DriftMarker) || !strings.Contains(r.Log, "/etc/docker/daemon.json") {
		t.Fatalf("a changed protected file must stop provisioning with exit 87:\n%s", r.Dump())
	}
	if r.File("ran.after") != "" {
		t.Error("a step ran after the drift was detected")
	}
}

func TestE2E_PreserveExisting_InotifyIsOnlyRaised(t *testing.T) {
	c := testCluster("control-plane", "cpu", true)
	phases := captureCP(t, c)
	for _, tc := range []struct {
		val        string
		wantRaised bool
	}{{"128", true}, {"2000000", false}} {
		r := e2esandbox.Run(t, e2esandbox.Options{
			Script: stepsScript(phases[2].Steps), Setup: e2eSetup, Stubs: e2eStubs(),
			Env:   []string{"FAKE_SYSCTL_VAL=" + tc.val},
			After: "cat /etc/sysctl.d/99-cnlab-inotify.conf > $OUT/inotify.conf 2>/dev/null\n",
		})
		if r.ExitCode != 0 {
			t.Fatalf("%s: %s", tc.val, r.Dump())
		}
		raised := strings.Contains(r.Calls(), "sysctl -w fs.inotify.max_user_watches=1048576")
		if raised != tc.wantRaised || (r.File("inotify.conf") != "") != tc.wantRaised {
			t.Errorf("current limit %s: raised=%v, want %v (calls:\n%s)", tc.val, raised, tc.wantRaised, r.Calls())
		}
	}
}

// TestE2E_PreserveExisting_ExistingMountPointIsKept: a host that already has an fstab line for the shared
// checkpoint-storage mount point (found on a real node image) keeps that line untouched, and the provisioner
// records nothing about it.
func TestE2E_PreserveExisting_ExistingMountPointIsKept(t *testing.T) {
	c := testCluster("control-plane", "cpu", true)
	phases := captureCP(t, c)
	const own = "172.168.0.9:/srv/nfs/k8s/checkpoint-storage /shared-pvc/checkpoint-storage nfs defaults,_netdev,nofail 0 0"
	script := stepsScript(append(append([]string{}, phases[0].Steps...), phases[1].Steps...)) + `
cp /etc/fstab $OUT/fstab.after
cp /var/lib/cnlab-provisioner/ledger $OUT/ledger.after
`
	r := e2esandbox.Run(t, e2esandbox.Options{
		Script: script, Stubs: e2eStubs(),
		Setup: e2eSetup + "printf '%s\\n' '" + own + "' >> /etc/fstab\n",
	})
	if r.ExitCode != 0 {
		t.Fatalf("NFS phase failed:\n%s", r.Dump())
	}
	fstab := r.File("fstab.after")
	if !strings.Contains(fstab, own) || strings.Contains(fstab, "172.168.0.9:/srv/nfs/k8s/checkpoint-storage /shared-pvc/checkpoint-storage nfs defaults,_netdev,nofail,x-systemd") {
		t.Errorf("the host's own line must be kept and not replaced:\n%s", fstab)
	}
	if strings.Count(fstab, "/shared-pvc/checkpoint-storage") != 1 {
		t.Errorf("exactly the host's one line for the mount point must remain:\n%s", fstab)
	}
	if strings.Contains(r.File("ledger.after"), "fstab /shared-pvc/checkpoint-storage") {
		t.Error("the provisioner must not claim a line it did not write")
	}
	if !strings.Contains(r.Log, "left untouched") {
		t.Errorf("the step must say that it left the mount alone:\n%s", r.Log)
	}
}

// TestE2E_PreserveExisting_ResetUnholdsAndPurgesOwnPackages: the provisioner holds kubelet, kubeadm and kubectl,
// and apt aborts a purge that contains a held package, so the teardown unholds exactly the packages of its
// ledger first and then purges them (found on a real VM: they were all left installed).
func TestE2E_PreserveExisting_ResetUnholdsAndPurgesOwnPackages(t *testing.T) {
	script := stepsScript([]string{safety.ResetScript()})
	stubs := e2eStubs()
	stubs["dpkg"] = "exit 0\n"
	stubs["apt-mark"] = `echo "apt-mark $*" >> "$FAKE_LOG/calls.log"` + "\n"
	stubs["apt-get"] = `echo "apt-get $*" >> "$FAKE_LOG/calls.log"
case " $* " in *" -s "*) for a in "$@"; do case "$a" in -*|purge) ;; *) echo "Purg $a [1]";; esac; done;; esac
exit 0
`
	r := e2esandbox.Run(t, e2esandbox.Options{
		Script: script, Stubs: stubs,
		Setup: e2eSetup + `mkdir -p /var/lib/cnlab-provisioner
printf 'pkg kubelet\npkg kubeadm\npkg kubectl\npkg cri-tools\n' > /var/lib/cnlab-provisioner/ledger
`,
	})
	if r.ExitCode != 0 {
		t.Fatalf("teardown failed:\n%s", r.Dump())
	}
	calls := r.Calls()
	unhold := strings.Index(calls, "apt-mark unhold cri-tools kubeadm kubectl kubelet")
	purge := strings.Index(calls, "purge -y cri-tools kubeadm kubectl kubelet")
	if unhold < 0 || purge < 0 || unhold > purge {
		t.Fatalf("the ledger's packages must be unheld before they are purged:\n%s", calls)
	}
	if strings.Contains(calls, "autoremove") {
		t.Errorf("the teardown must never autoremove:\n%s", calls)
	}
}
