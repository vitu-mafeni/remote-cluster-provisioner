#!/usr/bin/env bash
# Run against the rehearsal Kubernetes cluster after the worker joins and scheduling is enabled.
set -euo pipefail

all_gpus=0
check_config=0
while [[ ${1:-} = --* ]]; do
  case "$1" in
    --all-gpus) all_gpus=1 ;;
    --check-config) check_config=1 ;;
    *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
  shift
done
[[ $# = 4 ]] || {
  echo 'usage: hallym-real-gpu-cluster.sh [--check-config] [--all-gpus] KUBE_CONTEXT WORKER INVENTORY_DIRECTORY WORKER_STATE_DIRECTORY' >&2
  exit 2
}
context=$1
worker=$2
state=$3
worker_state=$4
export LC_ALL=C
fail() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=15s "$@"; }

[[ "$worker_state" =~ ^/[a-zA-Z0-9_./-]+$ && "$worker_state" != *..* ]] || fail 'provide an absolute worker state directory'
[[ "$worker" =~ ^[a-z0-9][a-z0-9.-]*$ ]] || fail 'invalid worker name'
[[ -s "$state/allowed.txt" && -s "$state/research.txt" && -s "$state/inventory.txt" ]] ||
  fail 'copy the three GPU inventory files from the rehearsal worker first'
[[ $(sort -u "$state/allowed.txt" | wc -l) = 3 && $(sort -u "$state/research.txt" | wc -l) = 5 ]] ||
  fail 'expected three platform and five research GPUs'
diff -u "$state/inventory.txt" <(sort -u "$state/allowed.txt" "$state/research.txt")
[[ $(wc -l < "$state/inventory.txt") = 8 ]] || fail 'GPU sets overlap or the inventory is incomplete'

expected=$state/allowed.txt
if [[ "$all_gpus" = 1 ]]; then expected=$state/inventory.txt; fi
count=$(wc -l < "$expected")
too_many=$((count + 1))
node_json=$(k get node "$worker" -o json)
hostname_label=$(jq -er '.metadata.labels["kubernetes.io/hostname"]' <<< "$node_json")
[[ "$hostname_label" =~ ^[a-z0-9][a-z0-9.-]*$ ]] || fail 'invalid Kubernetes hostname label'
expected_cdi=$(sed 's|^|nvidia.com/gpu=|' "$expected" | paste -sd, -)
k -n kube-system get ds volcano-device-plugin -o json |
  jq -e --arg host "$hostname_label" --arg devices "$expected_cdi" '
    .spec.template.spec as $pod |
    $pod.runtimeClassName == "nvidia-cdi" and
    $pod.nodeSelector["kubernetes.io/hostname"] == $host and
    $pod.nodeSelector["infra.dcn.ssu.ac.kr/cdi-allocation-test"] == "on" and
    ([$pod.containers[] | .name] | sort) == ["monitor", "volcano-device-plugin"] and
    all($pod.containers[];
      .securityContext.privileged == false and
      ([.env[]? | select(.name == "NVIDIA_VISIBLE_DEVICES") | .value |
        split(",") | sort] == [($devices | split(",") | sort)]))
  ' >/dev/null || fail 'live Volcano DaemonSet does not match the expected worker and CDI allow-list'

if [[ "$check_config" = 1 ]]; then
  printf 'PASS live Volcano DaemonSet is scoped to %s and exactly %s approved CDI devices.\n' "$hostname_label" "$count"
  exit 0
fi

k -n kube-system rollout status ds/volcano-device-plugin --timeout=90s --request-timeout=100s
registration=
for attempt in {1..30}; do
  node_json=$(k get node "$worker" -o json)
  registration=$(jq -r '.metadata.annotations["volcano.sh/node-vgpu-register"] // ""' <<< "$node_json")
  [[ -n "$registration" ]] && break
  sleep 2
done
[[ -n "$registration" ]] || fail 'Volcano did not register GPUs on the worker'
diff -u "$expected" <(printf '%s' "$registration" | tr ':' '\n' | cut -d, -f1 | sed '/^$/d' | sort)
k -n gpu-operator get ds nvidia-operator-validator gpu-feature-discovery nvidia-dcgm-exporter -o json |
  jq -e 'all(.items[]; .status.desiredNumberScheduled > 0 and .status.numberReady == .status.desiredNumberScheduled)' >/dev/null
metrics=$(k get --raw /api/v1/namespaces/gpu-operator/services/http:nvidia-dcgm-exporter:9400/proxy/metrics)
diff -u "$state/inventory.txt" <(sed -n '/^DCGM_FI_DEV_GPU_UTIL{/s/.*UUID="\(GPU-[^"]*\)".*/\1/p' <<< "$metrics" | sort -u)
printf 'PASS Volcano advertises exactly %s approved GPUs. DCGM reports all eight.\n' "$count"

namespace="hallym-gpu-check-$(date +%s)-$$"
k create namespace "$namespace"
trap 'k delete namespace "$namespace" --ignore-not-found --wait=false' EXIT
k -n "$namespace" create -f - <<POD
apiVersion: v1
kind: Pod
metadata:
  name: approved-gpus
spec:
  schedulerName: volcano
  nodeSelector:
    kubernetes.io/hostname: "$hostname_label"
  restartPolicy: Never
  activeDeadlineSeconds: 180
  automountServiceAccountToken: false
  volumes:
    - name: burn
      hostPath:
        path: "$worker_state/burn"
        type: File
  containers:
    - name: gpu
      image: docker.io/nvidia/cuda:12.4.1-base-ubuntu22.04
      command:
        - /bin/sh
        - -ec
        - |
          /usr/bin/nvidia-smi -L
          device=0
          while [ "\$device" -lt "$count" ]; do
            /opt/burn --device "\$device" --seconds 3
            device=\$((device + 1))
          done
      volumeMounts:
        - name: burn
          mountPath: /opt/burn
          readOnly: true
      env:
        - name: NVIDIA_VISIBLE_DEVICES
          value: "all"
      resources:
        limits:
          volcano.sh/vgpu-number: $count
          volcano.sh/vgpu-memory: 32
POD

phase=
for attempt in {1..90}; do
  phase=$(k -n "$namespace" get pod approved-gpus -o jsonpath='{.status.phase}')
  [[ "$phase" = Succeeded || "$phase" = Failed ]] && break
  sleep 2
done
if [[ "$phase" != Succeeded ]]; then
  k -n "$namespace" describe pod approved-gpus
  fail 'approved-GPU probe did not succeed'
fi
logs=$(k -n "$namespace" logs approved-gpus)
diff -u "$expected" <(sed -n 's/^GPU .*UUID: \(GPU-[^)]*\)).*/\1/p' <<< "$logs" | sort)
diff -u "$expected" <(sed -n '/^burn: using device /s/.* \(GPU-[[:xdigit:]-]*\)$/\1/p' <<< "$logs" | sort)
[[ $(grep -cFx "burn: visible devices: $count" <<< "$logs") = "$count" ]] ||
  fail 'CUDA did not see exactly the approved number of GPUs'
k -n "$namespace" create -f - <<POD
apiVersion: v1
kind: Pod
metadata:
  name: too-many-gpus
spec:
  schedulerName: volcano
  nodeSelector:
    kubernetes.io/hostname: "$hostname_label"
  restartPolicy: Never
  activeDeadlineSeconds: 60
  automountServiceAccountToken: false
  containers:
    - name: check
      image: docker.io/nvidia/cuda:12.4.1-base-ubuntu22.04
      command: ["/bin/true"]
      resources:
        limits:
          volcano.sh/vgpu-number: $too_many
          volcano.sh/vgpu-memory: 32
POD
for attempt in {1..10}; do
  assigned=$(k -n "$namespace" get pod too-many-gpus -o jsonpath='{.spec.nodeName}')
  [[ -z "$assigned" ]] ||
    fail 'over-capacity request was assigned to the worker'
  sleep 2
done
k -n "$namespace" get events --field-selector involvedObject.name=too-many-gpus,reason=FailedScheduling -o json |
  jq -e 'any(.items[]; (.source.component=="volcano" or .reportingComponent=="volcano") and (.message | test("hami-vgpuDeviceSharing|Insufficient volcano.sh/vgpu-number"; "i")))' >/dev/null ||
  fail 'no GPU-specific Volcano scheduling rejection was observed'
printf 'PASS CUDA ran on exactly %s approved GPUs. Volcano rejected a request for %s GPUs.\n' "$count" "$too_many"
