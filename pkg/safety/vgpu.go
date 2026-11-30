package safety

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// VGPUPluginVariant is the PackageVariant that carries the Volcano vGPU device plugin HelmRelease (Volcano scheduler).
const VGPUPluginVariant = "volcano-vgpu-device-plugin-variant"

// VGPUPluginAllowListSource returns a Starlark program (for the kpt starlark function, GPUOperatorMutatorImage) that
// limits the vGPU device plugin to the GPUs of spec.safety.gpuAllowList.
//
// The plugin loads NVML and advertises every GPU it can see as vGPU slices. Its chart sets NVIDIA_VISIBLE_DEVICES=all and
// offers no value to change that, so labelling a node gpu=on (the step the operator withholds) would hand the whole host,
// including GPUs the owners' own workloads use, to the platform. The function adds a post-renderer entry that sets
// NVIDIA_VISIBLE_DEVICES of the plugin and of its monitor to the allow-list and takes them out of privileged mode.
// Both steps are needed: the plugin runs under the nvidia-legacy runtime class, whose hook mounts only the listed GPUs,
// but a privileged container is given every device node of the host whatever NVIDIA_VISIBLE_DEVICES says (rehearsal:
// with the variable set and privileged left on, nvidia-smi inside the plugin still listed both GPUs and the node
// advertised all of them). The chart's other security settings (SYS_ADMIN, host paths) stay. It is a separate
// postRenderers entry (applied after the package's own), so it keeps working when the package's patches change.
func VGPUPluginAllowListSource(allow []string) string {
	visible := strings.Join(allow, ",")
	value := yamlString(visible)
	patch := "apiVersion: apps/v1\nkind: DaemonSet\nmetadata:\n  name: volcano-device-plugin\nspec:\n  template:\n    spec:\n      containers:\n" +
		"      - name: volcano-device-plugin\n        securityContext:\n          privileged: false\n        env:\n        - name: NVIDIA_VISIBLE_DEVICES\n          value: " + value + "\n" +
		"      - name: monitor\n        securityContext:\n          privileged: false\n        env:\n        - name: NVIDIA_VISIBLE_DEVICES\n          value: " + value + "\n"
	return fmt.Sprintf(`PATCH = %s

def restrict(resources):
  for r in resources:
    if r.get("kind") != "HelmRelease" or r.get("metadata", {}).get("name") != "volcano-vgpu-device-plugin":
      continue
    spec = r.setdefault("spec", {})
    renderers = spec.setdefault("postRenderers", [])
    renderers.append({"kustomize": {"patches": [{"target": {"kind": "DaemonSet", "name": "volcano-device-plugin"}, "patch": PATCH}]}})

restrict(ctx.resource_list["items"])
`, starlarkString(patch))
}

// yamlString is a YAML double-quoted scalar (JSON strings are valid YAML).
func yamlString(s string) string { return starlarkString(s) }

// starlarkString is s as a double-quoted literal Starlark and YAML both read back to s.
func starlarkString(s string) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSpace(b.String())
}
