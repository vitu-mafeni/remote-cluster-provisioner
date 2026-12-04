package safety

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// VGPUPluginVariant is the PackageVariant that carries the Volcano vGPU device plugin HelmRelease (Volcano scheduler).
const VGPUPluginVariant = "volcano-vgpu-device-plugin-variant"

// VGPUPluginAllowListSource splits the Volcano plugin between shared hosts and
// dedicated cloud workers. Only the cloud DaemonSet has unrestricted GPU access.
func VGPUPluginAllowListSource(allow []string) string {
	const daemonSet = `apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: volcano-device-plugin
spec:
`
	const placement = `      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
            - matchExpressions:
              - key: ml.dcn.ssu.ac.kr/provider
                operator: %s
                values: ["AWS", "GCP"]
%s`
	const template = "  template:\n    spec:\n"
	value := yamlString(strings.Join(allow, ","))
	restrictedPatch := "# PreserveExisting shared-host placement\n" + daemonSet + template + "      nodeSelector:\n        gpu: \"on\"\n" +
		fmt.Sprintf(placement, "NotIn", "") +
		"      containers:\n"
	for _, name := range []string{"volcano-device-plugin", "monitor"} {
		restrictedPatch += fmt.Sprintf(`      - name: %s
        securityContext:
          privileged: false
        env:
        - name: NVIDIA_VISIBLE_DEVICES
          value: %s
`, name, value)
	}

	const cloudDaemonSet = "volcano-device-plugin-cloud"
	cloudPatch := daemonSet +
		"  selector:\n    matchLabels:\n      name: " + cloudDaemonSet + "\n" +
		"  template:\n    metadata:\n      labels:\n        name: " + cloudDaemonSet + "\n    spec:\n" +
		"      nodeSelector:\n        $patch: replace\n        gpu: \"on\"\n" +
		fmt.Sprintf(placement, "In", `              - key: infra.dcn.ssu.ac.kr/gpu-exposure
                operator: DoesNotExist
`) + `      containers:
      - name: volcano-device-plugin
        env:
        - name: NVIDIA_VISIBLE_DEVICES
          value: "all"
      - name: monitor
        env:
        - name: NVIDIA_VISIBLE_DEVICES
          value: "all"
`

	return fmt.Sprintf(`RESTRICTED_PATCH = %s
CLOUD_PATCH = %s
RELEASE = "volcano-vgpu-device-plugin"
CLOUD_RELEASE = RELEASE + "-cloud"

def daemonset_patch(patch):
  return {"target": {"kind": "DaemonSet", "name": "volcano-device-plugin"}, "patch": patch}

def delete_config(name):
  return {
    "target": {"kind": "ConfigMap", "name": name},
    "patch": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "\n$patch: delete\n",
  }

def managed_renderer(renderer):
  for patch in renderer.get("kustomize", {}).get("patches", []):
    if patch.get("patch", "").startswith("# PreserveExisting shared-host placement\n"):
      return True
  return False

def restrict(resources):
  for r in resources:
    if r.get("kind") != "HelmRelease" or r.get("metadata", {}).get("name") != RELEASE:
      continue
    spec = r.setdefault("spec", {})
    base_renderers = [renderer for renderer in spec.get("postRenderers", []) if not managed_renderer(renderer)]
    cloud_spec = dict(spec)
    cloud_spec["releaseName"] = CLOUD_RELEASE
    cloud_spec["dependsOn"] = spec.get("dependsOn", []) + [{"name": RELEASE}]
    # Share the original release's service account, RBAC and device config.
    values = dict(spec.get("values", {}))
    rbac = dict(values.get("rbac", {}))
    rbac["create"] = False
    values["rbac"] = rbac
    cloud_spec["values"] = values
    cloud_patches = [
      daemonset_patch(CLOUD_PATCH),
      delete_config("volcano-vgpu-device-config"),
      delete_config("volcano-vgpu-node-config"),
      daemonset_patch('[{"op":"replace","path":"/metadata/name","value":"volcano-device-plugin-cloud"}]'),
    ]
    cloud_spec["postRenderers"] = base_renderers + [{"kustomize": {"patches": cloud_patches}}]
    spec["postRenderers"] = base_renderers + [{"kustomize": {"patches": [daemonset_patch(RESTRICTED_PATCH)]}}]
    metadata = {"name": CLOUD_RELEASE}
    if "namespace" in r["metadata"]:
      metadata["namespace"] = r["metadata"]["namespace"]
    return {"apiVersion": r["apiVersion"], "kind": "HelmRelease", "metadata": metadata, "spec": cloud_spec}

def configure(resources):
  cloud = restrict(resources)
  if cloud == None:
    return
  namespace = cloud["metadata"].get("namespace")
  for i in range(len(resources)):
    r = resources[i]
    metadata = r.get("metadata", {})
    if r.get("kind") == "HelmRelease" and metadata.get("name") == CLOUD_RELEASE and metadata.get("namespace") == namespace:
      cloud["metadata"] = metadata
      resources[i] = cloud
      return
  resources.append(cloud)

configure(ctx.resource_list["items"])
`, starlarkString(restrictedPatch), starlarkString(cloudPatch))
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
