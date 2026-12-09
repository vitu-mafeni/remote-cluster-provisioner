package kubeadm

import (
	"fmt"
	"log"
	"strings"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/pkg/safety"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
)

// HostGatewayReadyLabel is applied to every node the provisioner adds
// (control-plane, SSH-joined workers, and NodeProvision cloud/on-prem nodes).
const HostGatewayReadyLabel = "storage.cnlab.ai/host-gateway-ready=true"

// This file holds the PreserveExisting (spec.safety.mode) variants of the
// provisioning phases. The standard phase lists are built unchanged and then
// transformed here by phase name, so the phase indices (stored as resume
// progress on the RemoteCluster) never change.

// prepareSafety validates spec.safety and, on a fresh run (startPhase 0), runs
// the read-only preflight. It returns a *safety.BlockedError when the host
// must not be touched; nothing has been changed on the node at that point.
func prepareSafety(client *sshhelper.Client, cluster *infrav1.RemoteCluster, startPhase int) (safety.Params, error) {
	p, err := safety.ParamsFor(cluster)
	if err != nil {
		return p, &safety.BlockedError{Findings: []safety.Finding{{Code: "invalid-spec", Severity: safety.SeverityBlock, Message: err.Error()}}}
	}
	if startPhase > 0 {
		// Resuming: the node already carries this run's own Kubernetes state, which the
		// preflight would (rightly) refuse. The baseline and ledger are on the node.
		return p, nil
	}
	findings, err := safety.RunPreflight(func(script string) (string, error) {
		return sshhelper.RunStdout(client, script)
	}, p)
	for _, f := range findings {
		log.Printf("[safety] %s: %s", f.Severity, f.String())
	}
	return p, err
}

// runPhasesGuarded is runPhases plus the drift guard after every phase: the
// protected host state must equal the baseline, otherwise provisioning stops
// at once with a *safety.DriftError. A step that refuses to continue (apt plan
// guard, file collision) is a *safety.RefusedError: the host is intact.
func runPhasesGuarded(client *sshhelper.Client, phases []ProvisionPhase, startPhase int, onPhaseComplete func(int), p safety.Params, secrets ...string) error {
	for i, phase := range phases {
		if i < startPhase {
			log.Printf("[phase %d/%d] Skipping %q (already completed)", i, len(phases)-1, phase.Name)
			continue
		}
		log.Printf("[phase %d/%d] Running %q (PreserveExisting)", i, len(phases)-1, phase.Name)
		for si, cmd := range phase.Steps {
			output, err := runStep(client, cmd)
			if err != nil {
				return classifySafetyError(phase.Name, output, sshhelper.StepError(fmt.Sprintf("phase %d (%s) step %d/%d", i, phase.Name, si+1, len(phase.Steps)), err, output, secrets...))
			}
		}
		if onPhaseComplete != nil {
			onPhaseComplete(i)
		}
		if err := guardCheck(client, p, phase.Name, secrets...); err != nil {
			return err
		}
	}
	return nil
}

// guardCheck runs the drift guard once.
func guardCheck(client *sshhelper.Client, p safety.Params, phase string, secrets ...string) error {
	output, err := runStep(client, safety.GuardCheckStep(p, phase))
	if err != nil {
		return classifySafetyError(phase, output, sshhelper.StepError(fmt.Sprintf("safety guard after phase %q", phase), err, output, secrets...))
	}
	return nil
}

// classifySafetyError turns the markers printed by the guards into typed errors.
func classifySafetyError(phase, output string, err error) error {
	switch {
	case strings.Contains(output, safety.DriftMarker):
		return &safety.DriftError{Phase: phase, Detail: safety.Excerpt(output, safety.DriftMarker)}
	case strings.Contains(output, safety.AptMarker), strings.Contains(output, safety.CollisionMarker), strings.Contains(output, safety.RefusedMarker):
		return &safety.RefusedError{Phase: phase, Detail: safety.Excerpt(output, safety.AptMarker, safety.CollisionMarker, safety.RefusedMarker)}
	}
	return err
}

// nfsClients restricts the NFS exports to the node and the pod range instead of '*'.
func nfsClients(nodeIP, podSubnet string) string {
	const opts = "(rw,sync,no_subtree_check,no_root_squash)"
	return nodeIP + opts + " " + podSubnet + opts
}

// nfsLedgerStep records the exports and the fstab entry the NFS phase added,
// unless the baseline already had them (those are not the provisioner's).
func nfsLedgerStep(clients string) string {
	return safety.WithGuards(fmt.Sprintf(`for line in '%[1]s %[3]s' '%[2]s %[3]s'; do
  grep -qxF -- "$line" "$CNLAB_DIR/exports.base" || cnlab_ledger "export $line"
done
grep -q '[[:space:]]%[4]s[[:space:]]' "$CNLAB_DIR/fstab.base" || cnlab_ledger "fstab %[4]s"`,
		"/srv/nfs/k8s", EGKernelspecsExportPath, clients, CheckpointMountPath))
}

// safeCRIOStartSteps starts CRI-O without wiping anything. The preflight proved
// no CRI-O ran on the host, so there is no stale state to clear and no reason
// for the standard phase's killall of every crio/conmon/crun process.
func safeCRIOStartSteps() []string {
	return []string{
		safety.WithGuards(`sudo systemctl daemon-reload
cnlab_enable_unit crio
sudo systemctl restart crio || { sudo journalctl -xeu crio.service --no-pager -n 60 >&2; false; }`),
		crioReadyCheck,
	}
}

// preserveCNIFlag makes every CNI plugin extraction skip files that already exist.
func preserveCNIFlag(steps []string) []string {
	out := make([]string, len(steps))
	for i, s := range steps {
		s = strings.ReplaceAll(s, "--no-same-owner --skip-old-files", "--no-same-owner")
		out[i] = strings.ReplaceAll(s, "--no-same-owner", "--no-same-owner --skip-old-files")
	}
	return out
}

// gpuAllowlistCmd records the GPUs the platform may use on the node and marks
// the exposure as pending. It replaces the gpu=on label: that label starts the
// GPU device plugin, which would advertise every GPU of the host.
func gpuAllowlistCmd(p safety.Params, nodeSelector string) string {
	return fmt.Sprintf("kubectl annotate %[1]s infra.dcn.ssu.ac.kr/gpu-allowlist=%[2]s --overwrite && kubectl label %[1]s infra.dcn.ssu.ac.kr/gpu-exposure=pending --overwrite",
		nodeSelector, strings.Join(p.GPUAllowList, ","))
}

// safeCPPhases returns the PreserveExisting form of the control-plane phases.
func safeCPPhases(phases []ProvisionPhase, p safety.Params, nodeIP string) []ProvisionPhase {
	clients := nfsClients(nodeIP, p.PodSubnet)
	out := make([]ProvisionPhase, len(phases))
	for i, ph := range phases {
		steps := ph.Steps
		switch ph.Name {
		case "Cleanup":
			steps = safety.CleanupSteps(p)
		case "NFS Server":
			steps = append(safety.RewriteSteps(guardExistingMount(steps), clients), nfsLedgerStep(clients))
		case "System Settings":
			steps = safety.SystemSettingsSteps(p)
		case "APT Repos", "K8s Install":
			steps = safety.RewriteSteps(steps, clients)
		case "CRI-O Start":
			steps = safeCRIOStartSteps()
		}
		// "CRI-O Install" already carries its own guards (pkg/runtime, PreserveHost).
		out[i] = ProvisionPhase{Name: ph.Name, Steps: preserveCNIFlag(steps)}
	}
	return out
}

// safeWorkerPhases returns the PreserveExisting form of the worker phases.
func safeWorkerPhases(phases []ProvisionPhase, p safety.Params) []ProvisionPhase {
	out := make([]ProvisionPhase, len(phases))
	for i, ph := range phases {
		steps := ph.Steps
		switch ph.Name {
		case "Cleanup":
			steps = safety.CleanupSteps(p)
		case "System Settings":
			steps = safety.SystemSettingsSteps(p)
		case "APT Repos", "K8s Install":
			steps = safety.RewriteSteps(steps, "")
		case "CRI-O Start":
			steps = safeCRIOStartSteps()
		case "kubeadm Join":
			// The first step of the standard phase configures chrony and the timezone.
			steps = append([]string{safety.TimeSyncCheckStep()}, steps[1:]...)
		case "Shared Storage":
			steps = append(safety.RewriteSteps(guardExistingMount(steps), ""), safety.WithGuards(fmt.Sprintf(
				`grep -q '[[:space:]]%[1]s[[:space:]]' "$CNLAB_DIR/fstab.base" || cnlab_ledger "fstab %[1]s"`, CheckpointMountPath)))
		}
		out[i] = ProvisionPhase{Name: ph.Name, Steps: preserveCNIFlag(steps)}
	}
	return out
}

// cpTimeSyncStep is the control plane's time-sync step: the standard chrony
// configuration, or in PreserveExisting mode only a check of the host clock.
func cpTimeSyncStep(nodeIP string, cluster *infrav1.RemoteCluster, safe bool) string {
	if safe {
		return safety.TimeSyncCheckStep()
	}
	return ControlPlaneTimeSyncStep(nodeIP, !cluster.Spec.DisableVPN)
}

// phaseHookForTest, when set (tests only), receives the phases about to run and
// its error is returned instead of running them, so a test can inspect the real
// step text of the standard and the PreserveExisting flow without a node.
var phaseHookForTest func(phases []ProvisionPhase) error

// guardExistingMount turns the shared checkpoint-storage mount step into a no-op when that mount point is
// already configured (an fstab line) or mounted on the host. The standard snippet deletes every fstab line
// of the mount point and writes its own, which would replace a line the provisioner does not own.
func guardExistingMount(steps []string) []string {
	out := make([]string, len(steps))
	for i, s := range steps {
		if strings.Contains(s, "NFS_FSTAB=") {
			s = fmt.Sprintf(`if grep -qs '[[:space:]]%[1]s[[:space:]]' /etc/fstab || mountpoint -q %[1]s 2>/dev/null; then
  echo "SAFETY: %[1]s is already configured on this host: its fstab line and mount are left untouched"
else
%[2]s
fi`, CheckpointMountPath, s)
		}
		out[i] = s
	}
	return out
}
