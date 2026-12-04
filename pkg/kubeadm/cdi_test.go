package kubeadm

import (
	"os/exec"
	"strings"
	"testing"
)

func TestCRIOCDIDropInSteps(t *testing.T) {
	steps := crioCDIDropInSteps()
	joined := strings.Join(steps, "\n")
	for _, want := range []string{"enable_cdi = true", "/etc/crio/crio.conf.d/99-cdi.conf", "/etc/cdi", "/var/run/cdi"} {
		if !strings.Contains(joined, want) {
			t.Errorf("CDI drop-in steps missing %q", want)
		}
	}
	// Idempotent: the config file is only written when absent, so a retry or a
	// node that already has it never fails or rewrites it.
	if !strings.Contains(joined, "test -f /etc/crio/crio.conf.d/99-cdi.conf ||") {
		t.Error("CDI drop-in must be guarded by an existence check")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	for i, s := range steps {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(s)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("step %d: bash -n failed: %v\n%s", i, err, out)
		}
	}
}

func TestNvidiaLegacyRuntimeSteps(t *testing.T) {
	steps := nvidiaLegacyRuntimeSteps()
	joined := strings.Join(steps, "\n")
	for _, want := range []string{"/etc/crio/crio.conf.d/9998-nvidia-legacy.conf", "nvidia-legacy", "nvidia-container-runtime.legacy", `runtime_type = "oci"`} {
		if !strings.Contains(joined, want) {
			t.Errorf("nvidia-legacy steps missing %q", want)
		}
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	for i, s := range steps {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(s)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("step %d: bash -n failed: %v\n%s", i, err, out)
		}
	}
}

// TestGPURuntimeStepsForEveryGPUNode: a GPU node, control plane or worker, gets the CDI drop-in and, with the
// Volcano scheduler, the nvidia-legacy handler (the safe variant in PreserveExisting mode); a node without GPUs
// gets nothing.
func TestGPURuntimeStepsForEveryGPUNode(t *testing.T) {
	if got := gpuRuntimeSteps("cpu", "volcano", false); len(got) != 0 {
		t.Errorf("a CPU node must get no GPU config: %v", got)
	}
	cdiOnly := strings.Join(gpuRuntimeSteps("gpu", "kueue", false), "\n")
	if !strings.Contains(cdiOnly, "99-cdi.conf") || strings.Contains(cdiOnly, "nvidia-legacy") {
		t.Errorf("without Volcano only CDI is configured:\n%s", cdiOnly)
	}
	std := strings.Join(gpuRuntimeSteps("GPU", "volcano", false), "\n")
	if !strings.Contains(std, "99-cdi.conf") || !strings.Contains(std, "9998-nvidia-legacy.conf") || strings.Contains(std, "SAFETY-REFUSED") {
		t.Errorf("standard mode: CDI + the legacy handler:\n%s", std)
	}
	safe := strings.Join(gpuRuntimeSteps("gpu", "volcano", true), "\n")
	if !strings.Contains(safe, "99-cdi.conf") || !strings.Contains(safe, "9998-nvidia-legacy.conf") || !strings.Contains(safe, "SAFETY-REFUSED") {
		t.Errorf("PreserveExisting: CDI + the guarded legacy handler:\n%s", safe)
	}
}
