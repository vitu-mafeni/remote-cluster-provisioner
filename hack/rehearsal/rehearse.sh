#!/usr/bin/env bash
# rehearse.sh - end-to-end rehearsal of the PreserveExisting install on a machine that imitates the Hallym DGX.
#
# It builds an ISOLATED management cluster (kind, its own kubeconfig; the live cluster is never touched), runs the
# NEW operator from this working tree as a local process against it, turns the target server into a stand-in for
# the Hallym host (simulate-hallym-host.sh), and then installs through a RemoteCluster exactly as on the day:
#
#   hack/rehearsal/rehearse.sh all --target ubuntu@192.0.2.50 --ssh-key ~/.ssh/id_ed25519
#
# Stages of `all`: up -> target-setup -> blocked-paths -> install -> checks -> delete -> final verify -> down.
#   up             kind cluster, CRDs of this tree, a stub for Porch's PackageVariant CRD, the operator binary
#   target-setup   copies and runs the simulation on the target (RECONFIGURES the target: ufw, Docker, sshd, users...)
#   network        Cilium under the managed firewall: Cilium/CoreDNS ready; pod-to-pod, Service, DNS, API, internet, NodePort;
#                  ufw policy and tagged rules; the host owners' Docker networking (published port, outbound, new container)
#   flux           installs Flux and delivers Volcano and the vGPU plugin through the platform's own HelmReleases (valuesFrom,
#                  post-renderers, a GitRepository pinned to a commit); gpu=on exposes the allow-list only; then the procedure that
#                  makes the platform see all GPUs (drop the allow-list post-renderer) and the way back
#   gpu-job-start  compiles a CUDA program on the target and runs it as a host owner's job in Docker on the target's second real
#                  GPU (not in the allow-list); it must run through every stage below, same process, no throughput drop
#                  (gpu-job-check compares it with itself; gpu-job-remove stops it)
#   toolkit-refusal  /usr/local/nvidia/toolkit without nvidia-container-runtime.legacy: the operator must refuse, leave the
#                  directory exactly as it was, and the teardown must restore the baseline
#   blocked-paths  a busy GPU in the allow-list and the k3s kubectl leftover must BLOCK before anything is changed
#   install        the real RemoteCluster (allow-list = the target's real GPUs); the leftover is renamed when the
#                  preflight reports it, and the operator carries on by itself; host verified every 2 minutes
#   checks         no gpu=on, allow-list recorded, gpu-operator-variant carries the safe-values function, host undisturbed
#   gpu-operator   runs the function the operator put in the PackageVariant on the platform's real HelmRelease, then
#                  installs that chart on the target (the rehearsal has no Flux): driver, toolkit, device plugin and
#                  MIG manager must not appear, the host must stay as it was, and the chart is removed again
#   vgpu           installs Volcano and the vGPU device plugin as the platform ships them: with no gpu=on the plugin
#                  must run nowhere; with gpu=on and WITHOUT the operator's allow-list function it exposes every GPU
#                  (control); with the function it exposes only the allow-list, and a workload lands on that GPU only
#   delete         deleting the RemoteCluster must leave the host as the baseline
#   down           stops the operator, deletes the kind cluster
# Also: status, verify (host), report, and each stage on its own. Everything is logged in $REHEARSAL_DIR (~/.cnlab-rehearsal).
#
# For an eight-GPU worker, run the dedicated workflow directly on the host:
#   hack/rehearsal/rehearse.sh real-gpu inventory
#   hack/rehearsal/rehearse.sh real-gpu start --indices 0 1 2 3 4
#
# Options: --target user@ip  --ssh-key FILE  [--ssh-port 22] [--k8s-version v1.34.2] [--runtime-version V]
#          [--runtime-os-variant auto] [--timeout MIN=60] [--manage-firewall] [--allow-gpus N=2] [--no-kubectl-fix] [--keep] [--yes]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case ${1:-} in
  real-gpu)
    shift
    if [ "${1:-}" = setup ]; then shift; exec "$HERE/hallym-node.sh" setup --real-eight "$@"; fi
    exec "$HERE/hallym-real-gpu-host.sh" "$@"
    ;;
  real-gpu-cluster) shift; exec "$HERE/hallym-real-gpu-cluster.sh" "$@" ;;
esac
REPO="$(cd "$HERE/../.." && pwd)"
RDIR="${REHEARSAL_DIR:-$HOME/.cnlab-rehearsal}"
CLUSTER=rehearsal-mgmt
CTX="kind-$CLUSTER"
KCFG="$RDIR/kubeconfig"
OP_LOG="$RDIR/operator.log"
OP_PID="$RDIR/operator.pid"
CR=shared-gpu-box
SIM=simulate-hallym-host.sh
CONFIRM=this-is-a-disposable-vm

ALLOW_N=2
TARGET="" KEY="" PORT=22 K8S=v1.34.2 RT_VERSION=1.0.3 RT_VARIANT=auto RT_USER="" RT_TOKEN_FILE="" TIMEOUT_MIN=60 MANAGE_FW=0 FIX_KUBECTL=1 KEEP=0 YES=0
RT_EXCLUDE=(/usr/bin/runc) # Docker's containerd.io owns /usr/bin/runc on the Hallym host; the runtime package ships its own
RESULTS=()

say() { printf '\n==> %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
result() { RESULTS+=("$1|$2|${3:-}"); printf '  [%s] %s %s\n' "$1" "$2" "${3:+- $3}"; }

# ---------------------------------------------------------------------------------------------
# the management cluster is ONLY ever reached through this wrapper, and only if it is the local kind cluster
# ---------------------------------------------------------------------------------------------
K() { kubectl --kubeconfig "$KCFG" --context "$CTX" "$@"; }

guard_mgmt() {
  [ -f "$KCFG" ] || die "no rehearsal management cluster: run '$0 up' first"
  local ctx server
  ctx=$(kubectl --kubeconfig "$KCFG" config current-context 2>/dev/null || true)
  [ "$ctx" = "$CTX" ] || die "the rehearsal kubeconfig points at '$ctx', not '$CTX'; refusing"
  server=$(kubectl --kubeconfig "$KCFG" config view --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null || true)
  case "$server" in https://127.0.0.1:*|https://localhost:*|https://\[::1\]:*) ;; *) die "the rehearsal API server is '$server', not a local kind cluster; refusing";; esac
}

# ---------------------------------------------------------------------------------------------
# options
# ---------------------------------------------------------------------------------------------
parse() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --target) TARGET="${2:?}"; shift 2;;
      --ssh-key) KEY="${2:?}"; shift 2;;
      --ssh-port) PORT="${2:?}"; shift 2;;
      --k8s-version) K8S="${2:?}"; shift 2;;
      --runtime-version) RT_VERSION="${2:?}"; shift 2;;
      --runtime-os-variant) RT_VARIANT="${2:?}"; shift 2;;
      --runtime-user) RT_USER="${2:?}"; shift 2;;
      --runtime-token-file) RT_TOKEN_FILE="${2:?}"; shift 2;;
      --runtime-exclude) RT_EXCLUDE+=("${2:?}"); shift 2;;
      --no-runtime-exclude) RT_EXCLUDE=(); shift;;
      --timeout) TIMEOUT_MIN="${2:?}"; shift 2;;
      --manage-firewall) MANAGE_FW=1; shift;;
      --allow-gpus) ALLOW_N="${2:?}"; shift 2;;
      --no-kubectl-fix) FIX_KUBECTL=0; shift;;
      --keep) KEEP=1; shift;;
      --yes) YES=1; shift;;
      *) die "unknown option $1";;
    esac
  done
}

need_target() {
  [ -n "$TARGET" ] || die "--target user@ip is required"
  [ -r "$KEY" ] || die "--ssh-key FILE (readable private key) is required"
  SSH_USER="${TARGET%@*}"; HOST_IP="${TARGET#*@}"
  [[ "$HOST_IP" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "--target must be user@IPv4 (the operator needs an address bound on the node)"
}
T() { ssh -o BatchMode=yes -o ConnectTimeout=15 -o StrictHostKeyChecking=accept-new -p "$PORT" -i "$KEY" "$TARGET" "$@"; }
KUBECTL_T='/usr/bin/kubectl --kubeconfig "$HOME/.kube/config"'

# ---------------------------------------------------------------------------------------------
# up / down
# ---------------------------------------------------------------------------------------------
cmd_up() {
  for c in kind docker kubectl go; do command -v "$c" >/dev/null || die "$c is required"; done
  mkdir -p "$RDIR"
  if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
    say "creating the isolated management cluster (kind: $CLUSTER)"
    kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 180s
  else
    kind get kubeconfig --name "$CLUSTER" > "$KCFG"
  fi
  chmod 600 "$KCFG"
  guard_mgmt
  say "CRDs of this working tree + a stub for Porch's PackageVariant CRD"
  K apply -f "$REPO/config/crd/bases/" >/dev/null
  K apply -f - >/dev/null <<'EOF'
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: packagevariants.config.porch.kpt.dev
spec:
  group: config.porch.kpt.dev
  scope: Namespaced
  names: {kind: PackageVariant, listKind: PackageVariantList, plural: packagevariants, singular: packagevariant}
  versions:
    - name: v1alpha1
      served: true
      storage: true
      schema:
        openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}
EOF
  K wait --for=condition=Established crd/remoteclusters.infra.dcn.ssu.ac.kr --timeout=60s >/dev/null
  safety_known=$(K get crd remoteclusters.infra.dcn.ssu.ac.kr -o jsonpath='{.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.safety.properties.mode.enum}')
  [ -n "$safety_known" ] || die "the CRD does not know spec.safety.mode: refusing (an operator or CRD without it would run the standard, destructive flow)"
  note "spec.safety.mode is in the CRD: $safety_known"

  say "building the operator from this working tree"
  (cd "$REPO" && go build -o "$RDIR/manager" ./cmd)
  if [ -f "$OP_PID" ] && kill -0 "$(cat "$OP_PID")" 2>/dev/null; then
    # a running operator that predates the binary just built is stale: restart it (it must run this tree's code)
    if [ "$RDIR/manager" -nt "$OP_PID" ]; then note "operator is older than the binary just built: restarting it"; kill "$(cat "$OP_PID")" 2>/dev/null || true; sleep 3
    else note "operator already running (pid $(cat "$OP_PID"))"; return; fi
  fi
  say "starting the operator (local process, KUBECONFIG=$KCFG, log $OP_LOG)"
  # HOME is redirected so that, even if KUBECONFIG were ignored, the operator cannot fall back to ~/.kube/config (the live cluster)
  mkdir -p "$RDIR/fakehome"
  KUBECONFIG="$KCFG" HOME="$RDIR/fakehome" nohup "$RDIR/manager" --health-probe-bind-address=:18083 --metrics-bind-address=0 >"$OP_LOG" 2>&1 &
  echo $! > "$OP_PID"
  for _ in $(seq 1 60); do curl -fs http://127.0.0.1:18083/readyz >/dev/null 2>&1 && break; sleep 1; done
  curl -fs http://127.0.0.1:18083/readyz >/dev/null 2>&1 || { tail -20 "$OP_LOG"; die "the operator did not become ready"; }
  note "operator ready (pid $(cat "$OP_PID"))"
  result PASS "up" "isolated management cluster + operator"
}

cmd_down() {
  say "stopping the operator and deleting the rehearsal management cluster"
  [ ! -f "$OP_PID" ] || { kill "$(cat "$OP_PID")" 2>/dev/null || true; rm -f "$OP_PID"; }
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  rm -f "$KCFG"
}

# ---------------------------------------------------------------------------------------------
# the target
# ---------------------------------------------------------------------------------------------
cmd_target_setup() {
  need_target
  say "checking the target"
  T 'sudo -n true' || die "$TARGET needs passwordless sudo (the operator runs sudo without a password)"
  if T "ip -o addr show | awk '{print \$4}' | cut -d/ -f1 | grep -qx '$HOST_IP'"; then :; else
    note "$HOST_IP is not bound on the target (NAT, e.g. a cloud public IP): fine, spec.host is only used for SSH; the node IP is $(T "ip -4 route get 1.1.1.1 | sed -n 's/.* src \([0-9.]*\).*/\1/p'")"
  fi
  if T 'systemctl is-active kubelet k3s rke2-server; test -e /etc/kubernetes/admin.conf -o -e /etc/kubernetes/kubelet.conf && echo active' 2>/dev/null | grep -qx active; then
    die "the target runs Kubernetes (kubelet/k3s active, or /etc/kubernetes holds a cluster); refusing"
  fi
  target_clean
  note "target: $(T 'hostname; . /etc/os-release; echo $PRETTY_NAME; nvidia-smi -L 2>/dev/null | head -4' | tr '\n' ' ')"
  if [ "$YES" != 1 ]; then
    printf '\nThis RECONFIGURES %s: ufw (reset to the Hallym rules), Docker (daemon.json, restart), sshd (extra port 20040),\n' "$TARGET"
    printf 'hostname, timezone, 11 user accounts, a loop-mounted /raid/workspace, fake NVIDIA services and 6 job containers.\n'
    printf 'It is backed up first and can be undone with `%s restore` (best effort). Type the target address to continue: ' "$SIM"
    read -r ans; [ "$ans" = "$HOST_IP" ] || die "not confirmed"
  fi
  say "copying and running the simulation on the target"
  scp -q -P "$PORT" -i "$KEY" -o StrictHostKeyChecking=accept-new "$HERE/$SIM" "$TARGET:/tmp/$SIM"
  T "sudo CNLAB_SIM_CONFIRM=$CONFIRM SIM_ALLOW_BARE_METAL=1 SIM_KEEP_HOSTNAME=1 bash /tmp/$SIM setup" 2>&1 | tee "$RDIR/target-setup.log" | tail -25
  T "sudo bash /tmp/$SIM snapshot"
  result PASS "target-setup" "simulation running, baseline taken"
}

# A node image (kubelet waiting to join, CRI-O enabled, cnlab-runtime installed) does not look like the Hallym host,
# which has none of that, and its /usr/bin/runc belongs to cnlab-runtime instead of Docker. Remove it.
target_clean() {
  local pk
  pk=$(T 'for p in cnlab-runtime kubelet kubeadm kubectl cri-tools kubernetes-cni cri-o; do dpkg -s $p >/dev/null 2>&1 && printf "%s " $p; done; true')
  if [ -z "$pk" ] && ! T 'systemctl is-enabled kubelet crio' >/dev/null 2>&1; then return 0; fi
  say "the target carries pre-installed node software ($pk)"
  if [ "$YES" != 1 ]; then
    printf '    It is purged (kubelet/crio disabled; their config, state, apt source and keyring removed) so the target looks like Hallym.\n    Type the target address to continue: '
    read -r ans; [ "$ans" = "$HOST_IP" ] || die "not confirmed"
  fi
  T 'sudo systemctl disable --now kubelet crio >/dev/null 2>&1 || true
     for p in cnlab-runtime kubelet kubeadm kubectl cri-tools kubernetes-cni cri-o; do dpkg -s $p >/dev/null 2>&1 && sudo apt-mark unhold $p >/dev/null 2>&1; done
     sudo DEBIAN_FRONTEND=noninteractive apt-get purge -y '"$pk"' >/dev/null 2>&1 || true
     sudo rm -f /etc/apt/sources.list.d/kubernetes.list /etc/apt/keyrings/kubernetes-apt-keyring.gpg /etc/default/kubelet /etc/crictl.yaml /var/lib/node-bootstrap-complete /usr/local/bin/oras /usr/local/bin/crictl /usr/local/bin/crio /usr/local/bin/crun /usr/local/bin/conmon /usr/local/bin/cnlab-runtime
     sudo rm -rf /etc/systemd/system/kubelet.service.d /etc/crio /etc/cnlab /var/lib/kubelet /var/lib/crio /var/lib/containers /etc/containers /etc/criu
     sudo systemctl daemon-reload; sudo apt-get update -qq >/dev/null 2>&1 || true'
  T 'systemctl is-active kubelet crio 2>/dev/null | grep -c "^active"; dpkg -S /usr/bin/runc 2>&1 | head -1' | tr '\n' ' ' | sed 's/^/    after the clean-up: active units, runc owner: /'; echo
}

real_gpu_uuids() { T "sudo nvidia-smi --query-gpu=uuid --format=csv,noheader" | tr -d ' ' | grep -v '^GPU-00000000-0000-0000-0000-' || true; }
fake_busy_uuid() { echo "GPU-00000000-0000-0000-0000-000000000004"; }

target_verify() { T "sudo bash /tmp/$SIM verify" 2>&1; }

# ---------------------------------------------------------------------------------------------
# the RemoteCluster
# ---------------------------------------------------------------------------------------------
cr_yaml() { # $1 = name, rest = allow-list UUIDs
  local name="$1"; shift
  local u rt=""
  local cred=""
  [ -z "$RT_TOKEN_FILE" ] || cred=", credentialsRef: {name: cnlab-runtime-registry, namespace: default}"
  [ -z "$RT_VERSION" ] || rt="      cnlabRuntime: {version: \"$RT_VERSION\"${RT_VARIANT:+, osVariant: $RT_VARIANT}$cred}"
  local excl=""
  for u in "${RT_EXCLUDE[@]:-}"; do [ -z "$u" ] || excl+="    runtimeExcludePaths: [\"$u\"]"$'\n'; done
  cat <<EOF
apiVersion: infra.dcn.ssu.ac.kr/v1
kind: RemoteCluster
metadata:
  name: $name
  namespace: default
spec:
  clusterName: rehearsal
  host: "$HOST_IP"
  port: "$PORT"
  user: "$SSH_USER"
  disableVPN: true
  nodeInfo:
    nodeType: control-plane
    hardwareType: gpu
    softwareConfig:
      kubernetesVersion: "$K8S"
      schedulerType: volcano
$rt
  auth:
    sshPrivateKeySecretRef: {name: rehearsal-ssh, key: ssh-privatekey}
  gitConfig:
    enable: "false"
    gitServer: "http://git.invalid"
    gitUsername: rehearsal
    upstreamPlatformRepo: cnlab-catalog
    packageRevision: v1.0.0
  safety:
    mode: PreserveExisting
    gpuAllowList:
$(for u in "$@"; do printf '      - "%s"\n' "$u"; done)
$( [ "$MANAGE_FW" = 1 ] && printf '    firewall: {manage: true}\n' )
${excl%$'\n'}
EOF
}

apply_cr() { # fail closed: the object read back must carry spec.safety.mode, before the operator can act on it
  local name="$1"; shift
  guard_mgmt
  K create secret generic rehearsal-ssh --from-file=ssh-privatekey="$KEY" --dry-run=client -o yaml | K apply -f - >/dev/null
  if [ -n "$RT_TOKEN_FILE" ]; then
    [ -r "$RT_TOKEN_FILE" ] || die "--runtime-token-file $RT_TOKEN_FILE is not readable"
    K create secret generic cnlab-runtime-registry --from-literal=username="${RT_USER:?--runtime-user is required with --runtime-token-file}" \
      --from-file=token="$RT_TOKEN_FILE" --dry-run=client -o yaml | K apply -f - >/dev/null
  fi
  local mode
  mode=$(cr_yaml "$name" "$@" | K apply --dry-run=server -f - -o jsonpath='{.spec.safety.mode}')
  [ "$mode" = PreserveExisting ] || die "the API server would drop spec.safety (got '$mode'): refusing to create the RemoteCluster"
  cr_yaml "$name" "$@" | K apply -f - >/dev/null
}

status_line() { K get remotecluster "$1" -o jsonpath='{.status.phase}|{.status.message}' 2>/dev/null || true; }
wait_until() { # $1 name, $2 timeout seconds, $3 = bash condition on $phase and $msg, $4 = stall seconds (0 = off)
  local name="$1" deadline=$(( $(date +%s) + $2 )) cond="$3" stall="${4:-0}" line phase msg last="" since
  since=$(date +%s)
  while [ "$(date +%s)" -lt "$deadline" ]; do
    line=$(status_line "$name"); phase="${line%%|*}"; msg="${line#*|}"
    if [ "$line" != "$last" ]; then printf '    %s  %s | %s\n' "$(date +%T)" "$phase" "${msg:0:220}"; last="$line"; since=$(date +%s); fi
    if eval "$cond"; then return 0; fi
    # a Failed status that stays the same is not going to recover on its own
    if [ "$stall" -gt 0 ] && [ "$phase" = Failed ] && [ $(( $(date +%s) - since )) -ge "$stall" ]; then return 2; fi
    sleep 10
  done
  return 1
}
is_blocked_msg() { [[ "$1" == *"preflight blocked provisioning"* ]]; }

delete_cr() {
  K delete remotecluster "$1" --wait=false >/dev/null 2>&1 || true
  for _ in $(seq 1 90); do K get remotecluster "$1" >/dev/null 2>&1 || return 0; sleep 10; done
  return 1
}

WEBJOB=hallym-web

# Docker's own networking, as the host owners use it: a published port, a container reaching the internet through
# docker0, a new container starting. $1 = what moment this is. Passes only if all four work.
docker_net_check() {
  local out; out=$(T 'set +e
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 6 http://127.0.0.1:18080/); echo "published-port=$code"
    sudo docker exec hallym-web wget -q -T 8 -O /dev/null http://archive.ubuntu.com/ubuntu/dists/jammy/Release && echo "container-outbound=ok" || echo "container-outbound=FAIL"
    sudo docker exec rspark-gpu bash -c "exec 3<>/dev/tcp/1.1.1.1/443" 2>/dev/null && echo "job-container-outbound=ok" || echo "job-container-outbound=FAIL"
    sudo docker run --rm --pull=never ubuntu:22.04 true >/dev/null 2>&1 && echo "new-container=ok" || echo "new-container=FAIL"
    ip -br link show type bridge | awk "{print \$1}" | sort | tr "\n" " " | sed "s/^/bridges=/"; echo' 2>&1)
  echo "$out" | sed 's/^/    /'
  if grep -q "published-port=200" <<<"$out" && grep -q "container-outbound=ok" <<<"$out" && grep -q "job-container-outbound=ok" <<<"$out" && grep -q "new-container=ok" <<<"$out" && grep -q "docker0" <<<"$out"; then
    result PASS "Docker networking works, $1" "published port, container outbound, new container, docker0 present"
  else result FAIL "Docker networking, $1" "$(tr '\n' ' ' <<<"$out" | cut -c1-240)"; fi
}

cmd_network() {
  need_target; guard_mgmt
  say "network: Cilium under the managed firewall (ufw default-deny incoming and routed), and Docker's own networking next to it"
  local w="$RDIR/network"; rm -rf "$w"; mkdir -p "$w"
  # 1. Cilium and the cluster's own networking are healthy
  local cil; cil=$(T "$KUBECTL_T -n kube-system get ds cilium -o jsonpath='{.status.desiredNumberScheduled}/{.status.numberReady}'" 2>/dev/null || echo "none")
  local op; op=$(T "$KUBECTL_T -n kube-system get deploy cilium-operator -o jsonpath='{.status.readyReplicas}'" 2>/dev/null || echo 0)
  local dns; dns=$(T "$KUBECTL_T -n kube-system get deploy coredns -o jsonpath='{.status.readyReplicas}'" 2>/dev/null || echo 0)
  if [ "$cil" = "1/1" ] && [ "${op:-0}" -ge 1 ] && [ "${dns:-0}" -ge 1 ]; then result PASS "Cilium agent $cil, Cilium operator and CoreDNS ready"
  else result FAIL "Cilium / CoreDNS" "agent $cil, operator '$op', coredns '$dns'"; return 0; fi
  # 2. traffic that the firewall must let through for the cluster to work
  T "$KUBECTL_T apply -f -" >/dev/null <<'EOF'
apiVersion: v1
kind: Pod
metadata: {name: net-server, namespace: default, labels: {app: net-server}}
spec:
  containers:
  - {name: s, image: "docker.io/library/nginx:1.27-alpine", ports: [{containerPort: 80}]}
---
apiVersion: v1
kind: Service
metadata: {name: net-server, namespace: default}
spec:
  type: NodePort
  selector: {app: net-server}
  ports: [{port: 80, targetPort: 80, nodePort: 30777}]
---
apiVersion: v1
kind: Pod
metadata: {name: net-client, namespace: default}
spec:
  containers:
  - {name: c, image: "docker.io/library/busybox:1.36", command: ["sleep", "3600"]}
EOF
  T "$KUBECTL_T wait --for=condition=Ready pod/net-server pod/net-client --timeout=240s" >"$w/wait.out" 2>&1 || { result FAIL "test pods" "not Ready: $(tail -2 "$w/wait.out" | tr '\n' ' ')"; net_cleanup; return 0; }
  local sip; sip=$(T "$KUBECTL_T get pod net-server -o jsonpath='{.status.podIP}'")
  local x
  nt() { # label, command in the client pod
    if T "$KUBECTL_T exec net-client -- sh -c '$2'" >"$w/t.out" 2>&1; then result PASS "$1"; else result FAIL "$1" "$(tail -2 "$w/t.out" | tr '\n' ' ' | cut -c1-200)"; fi
  }
  nt "pod to pod (pod IP $sip)" "wget -q -T 6 -O /dev/null http://$sip/"
  nt "pod to Service (ClusterIP, kube-proxy/Cilium)" "wget -q -T 6 -O /dev/null http://net-server.default.svc.cluster.local/"
  nt "pod resolves cluster DNS (CoreDNS)" "nslookup kubernetes.default.svc.cluster.local >/dev/null"
  nt "pod reaches the Kubernetes API Service" "nc -z -w 6 kubernetes.default.svc.cluster.local 443"
  nt "pod reaches the internet (egress through Cilium masquerade)" "wget -q -T 8 -O /dev/null http://archive.ubuntu.com/ubuntu/dists/jammy/Release"
  if T "curl -s -o /dev/null -w '%{http_code}' --max-time 6 http://$sip/ | grep -q 200"; then result PASS "host to pod"; else result FAIL "host to pod" "no answer from $sip"; fi
  local nip np_lo=no np_ip=no; nip=$(T "$KUBECTL_T get node -o jsonpath='{.items[0].status.addresses[?(@.type==\"InternalIP\")].address}'" 2>/dev/null)
  T "curl -s -o /dev/null -w '%{http_code}' --max-time 6 http://127.0.0.1:30777/ | grep -q 200" && np_lo=yes
  T "curl -s -o /dev/null -w '%{http_code}' --max-time 6 http://$nip:30777/ | grep -q 200" && np_ip=yes
  T "echo '--- kube-proxy mode / routes'; $KUBECTL_T -n kube-system get cm kube-proxy -o jsonpath='{.data.config\\.conf}' 2>/dev/null | grep -E 'mode:|nodePortAddresses'; sysctl net.ipv4.conf.all.route_localnet; echo '--- listening'; sudo ss -ltnp 2>/dev/null | grep 30777; echo '--- ipvs'; sudo cat /proc/net/ip_vs 2>/dev/null | grep -i 7839 | head -3; echo '--- nat rules'; sudo iptables -t nat -S 2>/dev/null | grep -c 30777; echo '--- cilium services'; $KUBECTL_T -n kube-system exec ds/cilium -- cilium-dbg service list 2>/dev/null | grep -E '30777' | head -3" >"$w/nodeport.diag" 2>&1 || true
  sed 's/^/    nodeport: /' "$w/nodeport.diag" | head -24
  if [ "$np_ip" = yes ]; then result PASS "NodePort answers on the node address $nip" "loopback: $np_lo"
  elif [ "$np_lo" = yes ]; then result WARN "NodePort" "answers on 127.0.0.1 but not on $nip"
  else result FAIL "NodePort" "no answer on $nip:30777 or 127.0.0.1:30777; see $w/nodeport.diag"; fi
  # 3. the firewall: policy unchanged, the provisioner's own rules are tagged, nothing else of the owners' rules touched
  T 'sudo ufw status verbose; echo ---; sudo ufw status numbered' >"$w/ufw.out" 2>&1
  local tagged; tagged=$(grep -c 'cnlab-provisioner' "$w/ufw.out" || true)
  grep -q 'Default: deny (incoming), allow (outgoing), deny (routed)' "$w/ufw.out" && result PASS "ufw policy is still deny incoming / allow outgoing / deny routed" || result FAIL "ufw policy" "changed: $(grep Default "$w/ufw.out")"
  [ "$tagged" -gt 0 ] && result PASS "the provisioner added $tagged ufw rule line(s), all tagged cnlab-provisioner" || result WARN "ufw rules" "no tagged rule: the cluster only works if ufw allows pods through"
  grep 'cnlab-provisioner' "$w/ufw.out" | sed 's/^/    /' | head -8
  # 4. Docker next to Cilium
  docker_net_check "with Cilium and the managed firewall"
  # 5. nothing of the owners' rules or bridges changed (the host check includes iptables, bridges, ports, containers)
  local out; out=$(target_verify || true)
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host undisturbed with Cilium running"; else result FAIL "host with Cilium running" "$(grep -A4 FAIL <<<"$out" | head -10 | tr '\n' ' ')"; echo "$out" >"$w/verify.out"; fi
  net_cleanup
}

net_cleanup() { T "$KUBECTL_T delete pod net-server net-client --ignore-not-found --wait=false; $KUBECTL_T delete svc net-server --ignore-not-found" >/dev/null 2>&1 || true; }

# after the teardown: nothing of Cilium, kube-proxy or the firewall changes stays on the host
cmd_network_after() {
  need_target; guard_mgmt
  say "network after the teardown: nothing of Cilium, kube-proxy or the CNI is left, Docker networking still works"
  local left; left=$(T 'ip -br link | grep -E "^(cilium|flannel|cni0|kube-ipvs)" | awk "{print \$1}" | tr "\n" " "')
  [ -z "$left" ] && result PASS "no cilium_*, flannel, cni0 or kube-ipvs interface is left" || result FAIL "leftover interfaces" "$left"
  local chains; chains=$(T 'sudo iptables-save 2>/dev/null | grep -cE "CILIUM|KUBE-|cali-"; sudo ip6tables-save 2>/dev/null | grep -cE "CILIUM|KUBE-"; true' | tr '\n' ' ')
  [ "$(awk '{print $1+$2}' <<<"$chains")" = 0 ] && result PASS "no CILIUM / KUBE-* iptables chain or rule is left" || result FAIL "leftover iptables rules" "counts (v4 v6): $chains"
  local rt; rt=$(T 'ip route | grep -c cilium; ip rule | grep -c -iE "cilium|0x200|0x80"; ls /etc/cni/net.d 2>/dev/null | wc -l; ls /etc/sysctl.d 2>/dev/null | grep -ci cilium; mount | grep -ci cilium; true' | tr '\n' ' ')
  [ "$(awk '{s=0; for(i=1;i<=NF;i++) s+=$i; print s}' <<<"$rt")" = 0 ] && result PASS "no Cilium route, ip rule, CNI config, sysctl drop-in or mount is left" || result FAIL "leftovers" "routes/rules/cni.d/sysctl.d/mounts: $rt"
  local base now; base=$(cat "$RDIR/gpujob/rp_filter" 2>/dev/null || echo "?"); now=$(T 'sysctl -n net.ipv4.conf.all.rp_filter')
  if [ "$base" = "$now" ]; then result PASS "net.ipv4.conf.all.rp_filter is back to $base (Cilium sets it to 0 and leaves a sysctl drop-in)"
  else result FAIL "net.ipv4.conf.all.rp_filter" "was $base before the install, is $now"; fi
  local kc; kc=$(T 'systemctl list-unit-files 2>/dev/null | grep -c kubeconfig-refresh; ls /usr/local/bin/kubeconfig-refresh.sh /etc/systemd/system/kubeconfig-refresh.* 2>/dev/null | wc -l; sudo ls -d /sys/fs/bpf/cilium /run/cilium /etc/sysctl.d/99-zzz-override_cilium.conf 2>/dev/null | wc -l; mount | grep -c /run/cilium; true' | tr '\n' ' ')
  [ "$(awk '{print $1+$2+$3+$4}' <<<"$kc")" = 0 ] && result PASS "the kubeconfig-refresh timer and files, Cilium's BPF pins, run directory, cgroup mount and sysctl drop-in are gone" \
    || result FAIL "leftovers (kubeconfig-refresh units, files, BPF pins, mounts)" "counts: $kc"
  note "kernel IPVS table entries of kube-proxy left: $(T 'sudo wc -l < /proc/net/ip_vs' 2>/dev/null) lines (inert without kube-ipvs0; modules are never unloaded)"
  docker_net_check "after the teardown"
}

GPUJOB=hallym-cuda-job

cmd_gpu_job_start() {
  need_target; guard_mgmt
  say "a real CUDA job (the host owners') on the target's second real GPU, the one NOT in the allow-list: it must run untouched through everything below"
  GJ_W="$RDIR/gpujob"; rm -rf "$GJ_W"; mkdir -p "$GJ_W"
  local second; second=$(real_gpu_uuids | sed -n 2p)
  if [ -z "$second" ]; then result WARN "GPU job" "the target has only one real GPU: none is left outside the allow-list, stage skipped"; return 0; fi
  T 'sudo mkdir -p /raid/workspace/gpuburn /raid/workspace/jobs && sudo chown "$(id -u):$(id -g)" /raid/workspace/gpuburn'
  T 'cat > /raid/workspace/gpuburn/burn.cu' <"$HERE/gpujob/burn.cu"
  note "compiling the CUDA program in the CUDA devel image (first run pulls it)..."
  if ! T 'sudo docker run --rm -v /raid/workspace/gpuburn:/w docker.io/nvidia/cuda:12.4.1-devel-ubuntu22.04 nvcc -O2 -arch=sm_75 -cudart static -o /w/burn /w/burn.cu' >"$GJ_W/nvcc.out" 2>&1; then
    result FAIL "CUDA job build" "$(tail -3 "$GJ_W/nvcc.out" | tr '\n' ' ')"; return 0
  fi
  T "sudo docker rm -f $GPUJOB >/dev/null 2>&1; sudo rm -f /raid/workspace/jobs/$GPUJOB.hb /raid/workspace/jobs/$GPUJOB.rate
     sudo docker run -d --name $GPUJOB --restart unless-stopped --runtime nvidia-legacy -e NVIDIA_VISIBLE_DEVICES=$second \
       -v /raid/workspace/jobs:/jobs -v /raid/workspace/gpuburn:/opt/burn:ro docker.io/nvidia/cuda:12.4.1-base-ubuntu22.04 \
       /opt/burn/burn --device 0 --seconds 36000 --hb /jobs/$GPUJOB.hb --rate /jobs/$GPUJOB.rate" >"$GJ_W/start.out" 2>&1 \
    || { result FAIL "CUDA job start" "$(tail -3 "$GJ_W/start.out" | tr '\n' ' ')"; return 0; }
  sleep 20
  T "sudo docker logs $GPUJOB 2>&1 | head -5; wc -l < /raid/workspace/jobs/$GPUJOB.rate" >"$GJ_W/first.out" 2>&1 || true
  sed 's/^/    /' "$GJ_W/first.out"
  if grep -q "using device 0: .*$second" "$GJ_W/first.out" && [ "$(tail -1 "$GJ_W/first.out")" -gt 5 ] 2>/dev/null; then
    result PASS "the host owners' CUDA job runs on GPU $second" "it is not in the allow-list"
  else result FAIL "CUDA job start" "see $GJ_W/first.out"; return 0; fi
  T "sudo docker inspect -f '{{.State.StartedAt}} {{.RestartCount}} {{.State.Pid}}' $GPUJOB" >"$GJ_W/identity"
  echo "$second" >"$GJ_W/uuid"
  T 'sysctl -n net.ipv4.conf.all.rp_filter' >"$GJ_W/rp_filter" 2>/dev/null || true
  # a second host-owner workload that depends on Docker's bridge network: a web server with a published port
  T "sudo docker rm -f $WEBJOB >/dev/null 2>&1; sudo docker run -d --name $WEBJOB --restart unless-stopped -p 18080:80 docker.io/library/nginx:1.27-alpine" >"$GJ_W/web.out" 2>&1 \
    || result FAIL "web container start" "$(tail -2 "$GJ_W/web.out" | tr '\n' ' ')"
  sleep 3
  docker_net_check "before the install"
  T "sudo bash /tmp/$SIM snapshot" >/dev/null # the baseline now contains the job and the web container
}

# $1 = what moment this is; compares the job with itself since it started
cmd_gpu_job_check() {
  need_target; guard_mgmt
  [ -s "${GJ_W:-$RDIR/gpujob}/identity" ] || return 0
  GJ_W="${GJ_W:-$RDIR/gpujob}"
  say "the host owners' CUDA job, $1"
  local now; now=$(T "sudo docker inspect -f '{{.State.Running}} {{.State.StartedAt}} {{.RestartCount}} {{.State.Pid}}' $GPUJOB" 2>/dev/null || echo "missing")
  local was; was=$(cat "$GJ_W/identity")
  if [ "${now#true }" = "$was" ]; then result PASS "the job is the same process it was ($was: start time, restarts, PID)"
  else result FAIL "the CUDA job was restarted or stopped" "was '$was', now '$now'"; fi
  T 'python3 -' >"$GJ_W/stats.out" 2>&1 <<'PY' || true
import statistics, time
rows = []
for l in open('/raid/workspace/jobs/hallym-cuda-job.rate'):
    p = l.split()
    if len(p) == 2:
        rows.append((int(p[0]), int(p[1])))
base = statistics.median(k for _, k in rows[2:62])
gaps = [b[0] - a[0] for a, b in zip(rows, rows[1:])]
worst, at = None, None
for i in range(len(rows) - 10):
    m = sum(k for _, k in rows[i:i + 10]) / 10.0
    if worst is None or m < worst:
        worst, at = m, rows[i][0]
mean = sum(k for _, k in rows) / len(rows)
print("STATS samples=%d seconds=%d baseline=%.1f mean=%.1f worst10=%.1f ratio=%.2f at=%s maxgap=%d" % (
    len(rows), rows[-1][0] - rows[0][0], base, mean, worst, worst / base, time.strftime('%H:%M:%S', time.localtime(at)), max(gaps)))
PY
  sed 's/^/    /' "$GJ_W/stats.out"
  local ratio maxgap
  ratio=$(sed -n 's/.*ratio=\([0-9.]*\).*/\1/p' "$GJ_W/stats.out"); maxgap=$(sed -n 's/.*maxgap=\([0-9]*\).*/\1/p' "$GJ_W/stats.out")
  if [ -n "$ratio" ] && awk -v r="$ratio" -v g="${maxgap:-99}" 'BEGIN{exit !(r >= 0.8 && g <= 3)}'; then
    result PASS "the job's GPU throughput never dropped below 80% of its own baseline over any 10 s ($ratio), longest pause ${maxgap}s"
  else result FAIL "the CUDA job slowed down or paused" "$(cat "$GJ_W/stats.out")"; fi
}

cmd_gpu_job_remove() {
  need_target
  [ -s "${GJ_W:-$RDIR/gpujob}/identity" ] || return 0
  T "sudo docker rm -f $WEBJOB >/dev/null 2>&1; sudo docker rm -f $GPUJOB >/dev/null 2>&1; sudo rm -f /raid/workspace/jobs/$GPUJOB.hb /raid/workspace/jobs/$GPUJOB.rate; sudo rm -rf /raid/workspace/gpuburn" >/dev/null 2>&1 || true
  note "the CUDA job and its files were removed from the target"
}

FLUX_VERSION=v2.4.0

cmd_flux() {
  need_target; guard_mgmt
  say "Flux: the platform's own delivery path (HelmRelease, valuesFrom ConfigMaps, post-renderers, a pinned GitRepository) for Volcano and the vGPU plugin, then the procedure that makes the platform see all GPUs"
  FX_W="$RDIR/flux"; rm -rf "$FX_W"; mkdir -p "$FX_W"
  FX_OWN=0; FX_SMI=0; FX_DIR_BEFORE=$(T 'test -e /usr/local/vgpu && echo yes || echo no' 2>/dev/null || echo no)
  flux_stage || true
  flux_cleanup
}

flux_cleanup() {
  local w="$FX_W"
  T "export KUBECONFIG=\$HOME/.kube/config
     $KUBECTL_T -n kube-system delete helmrelease volcano-vgpu-device-plugin --ignore-not-found --wait=true --timeout=120s >/dev/null 2>&1
     $KUBECTL_T -n volcano-system delete helmrelease volcano --ignore-not-found --wait=true --timeout=180s >/dev/null 2>&1
     $KUBECTL_T -n kube-system delete gitrepository volcano-vgpu-device-plugin --ignore-not-found >/dev/null 2>&1
     $KUBECTL_T delete namespace volcano-system --wait=false >/dev/null 2>&1
     $KUBECTL_T -n kube-system delete cm volcano-vgpu-device-plugin-values --ignore-not-found >/dev/null 2>&1
     [ "$FX_OWN" = 1 ] && $KUBECTL_T delete --ignore-not-found --wait=false -f https://github.com/fluxcd/flux2/releases/download/$FLUX_VERSION/install.yaml >/dev/null 2>&1
     $KUBECTL_T label nodes --all gpu- >/dev/null 2>&1
     [ -f /tmp/flux-created-runtimeclass ] && $KUBECTL_T delete runtimeclass nvidia-legacy --ignore-not-found >/dev/null 2>&1
     rm -f /tmp/flux-created-runtimeclass" >"$w/cleanup.out" 2>&1 || true
  if [ "$FX_DIR_BEFORE" = no ]; then T 'sudo rm -rf /usr/local/vgpu' >/dev/null 2>&1 || true; fi
  [ "$FX_SMI" = 1 ] && T 'if [ -f /usr/local/bin/nvidia-smi.simwrap ]; then sudo mv /usr/local/bin/nvidia-smi.simwrap /usr/local/bin/nvidia-smi; fi' >/dev/null 2>&1 || true
  note "Flux, Volcano, the vGPU plugin, the gpu=on label and their files removed again"
}

flux_stage() {
  local fx="$HERE/fixtures" w="$FX_W"
  local allow; allow=$(T "$KUBECTL_T get nodes -o jsonpath='{.items[0].metadata.annotations.infra\\.dcn\\.ssu\\.ac\\.kr/gpu-allowlist}'" 2>/dev/null || true)
  if [ -z "$allow" ]; then result FAIL "Flux stage" "the node has no gpu-allowlist annotation (run the install first)"; return 0; fi
  local total nallow; total=$(real_gpu_uuids | wc -l); nallow=$(tr ',' '\n' <<<"$allow" | grep -c .)
  # the HelmRelease exactly as the operator's PackageVariant pipeline would hand it to Flux
  local _; for _ in $(seq 1 30); do K get packagevariants.config.porch.kpt.dev -o name 2>/dev/null | grep -q 'volcano-vgpu-device-plugin' && break; sleep 10; done
  K get packagevariants.config.porch.kpt.dev -o json | jq -c '[.items[] | select(.spec.upstream.package=="ml-platform/volcano-vgpu-device-plugin") | .spec.pipeline.mutators[]? | select(.image | contains("starlark"))][0]' >"$w/mutator.json"
  if [ "$(cat "$w/mutator.json")" = null ] || [ ! -s "$w/mutator.json" ]; then result FAIL "vGPU allow-list function" "not in the PackageVariant"; return 0; fi
  python3 - "$fx/vgpu/helmrelease.yaml" "$w/mutator.json" >"$w/resourcelist.yaml" <<'PY'
import json, sys, yaml
hr = yaml.safe_load(open(sys.argv[1])); m = json.load(open(sys.argv[2]))
print(yaml.safe_dump({"apiVersion": "config.kubernetes.io/v1", "kind": "ResourceList", "items": [hr],
    "functionConfig": {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": m["configMap"]["name"]}, "data": m["configMap"]}}))
PY
  docker run -i --rm "$(jq -r .image "$w/mutator.json")" <"$w/resourcelist.yaml" >"$w/out.yaml" 2>"$w/fn.err" || { result FAIL "vGPU allow-list function" "$(head -c 300 "$w/fn.err")"; return 0; }
  python3 -c 'import sys,yaml; print(yaml.safe_dump(yaml.safe_load(open(sys.argv[1]))["items"][0]))' "$w/out.yaml" >"$w/vgpu-helmrelease.restricted.yaml"
  # the same HelmRelease without the function's post-renderer entry (what the package ships): the "all GPUs" state
  python3 - "$w/vgpu-helmrelease.restricted.yaml" >"$w/vgpu-helmrelease.all.yaml" <<'PY'
import sys, yaml
d = yaml.safe_load(open(sys.argv[1])); d["spec"]["postRenderers"] = d["spec"]["postRenderers"][:1]
print(yaml.safe_dump(d))
PY

  # 1. Flux: the operator's Addons phase installs the helm and source controllers (catalog nephio/optional/flux-helm-controllers);
  #    one is installed here only when the cluster has none
  FX_OWN=0
  if T "$KUBECTL_T -n flux-system get deploy helm-controller source-controller" >"$w/flux-have.out" 2>&1; then
    note "Flux of the operator's Addons phase: $(T "$KUBECTL_T -n flux-system get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.spec.template.spec.containers[0].image} {end}'" 2>/dev/null | cut -c1-300)"
  else
    note "no Flux in the cluster: installing Flux $FLUX_VERSION (source and helm controllers)..."
    FX_OWN=1
    if ! T "$KUBECTL_T apply --server-side -f https://github.com/fluxcd/flux2/releases/download/$FLUX_VERSION/install.yaml" >"$w/flux-install.out" 2>&1; then result FAIL "Flux install" "$(tail -2 "$w/flux-install.out" | tr '\n' ' ')"; return 0; fi
  fi
  if ! T "$KUBECTL_T -n flux-system wait --for=condition=Available deploy helm-controller source-controller --timeout=300s" >"$w/flux-wait.out" 2>&1; then result FAIL "Flux controllers" "$(tail -3 "$w/flux-wait.out" | tr '\n' ' ')"; return 0; fi
  result PASS "Flux helm-controller and source-controller are available (installed by the operator, running on Cilium under the managed firewall)"

  T "if ! $KUBECTL_T get runtimeclass nvidia-legacy >/dev/null 2>&1; then printf 'apiVersion: node.k8s.io/v1\nkind: RuntimeClass\nmetadata:\n  name: nvidia-legacy\nhandler: nvidia-legacy\n' | $KUBECTL_T apply -f - >/dev/null && touch /tmp/flux-created-runtimeclass; fi"
  T 'if [ -f /usr/local/bin/nvidia-smi ] && head -c2 /usr/local/bin/nvidia-smi | grep -q "#!"; then sudo mv /usr/local/bin/nvidia-smi /usr/local/bin/nvidia-smi.simwrap; fi'; FX_SMI=1

  # 2. Volcano and the plugin as Flux objects, from the platform's own files
  T "$KUBECTL_T create namespace volcano-system" >/dev/null 2>&1 || true
  local f
  for f in volcano/helmrepository.yaml volcano/values.yaml volcano/helmrelease.yaml vgpu/gitrepository.yaml vgpu/values.yaml; do
    T "$KUBECTL_T apply -f -" <"$fx/$f" >>"$w/apply.out" 2>&1 || { result FAIL "applying $f" "$(tail -2 "$w/apply.out" | tr '\n' ' ')"; return 0; }
  done
  T "$KUBECTL_T apply -f -" <"$w/vgpu-helmrelease.restricted.yaml" >>"$w/apply.out" 2>&1 || { result FAIL "applying the vGPU HelmRelease" "$(tail -2 "$w/apply.out" | tr '\n' ' ')"; return 0; }
  note "waiting for Flux to reconcile Volcano and the vGPU plugin (chart download, install)..."
  T "$KUBECTL_T -n volcano-system wait helmrelease/volcano --for=condition=Ready --timeout=600s" >"$w/hr-volcano.out" 2>&1 \
    && result PASS "Flux installed Volcano (HelmRelease volcano Ready)" || { result FAIL "HelmRelease volcano" "$(T "$KUBECTL_T -n volcano-system get helmrelease volcano -o jsonpath='{.status.conditions[*].message}'" 2>&1 | cut -c1-240)"; return 0; }
  T "$KUBECTL_T -n kube-system wait helmrelease/volcano-vgpu-device-plugin --for=condition=Ready --timeout=600s" >"$w/hr-vgpu.out" 2>&1 \
    && result PASS "Flux installed the vGPU plugin from the pinned GitRepository commit (HelmRelease Ready)" \
    || { result FAIL "HelmRelease volcano-vgpu-device-plugin" "$(T "$KUBECTL_T -n kube-system get helmrelease volcano-vgpu-device-plugin -o jsonpath='{.status.conditions[*].message}'" 2>&1 | cut -c1-300)"; return 0; }

  # 3. withheld: the operator never sets gpu=on
  sleep 15
  local desired cap; desired=$(T "$KUBECTL_T -n kube-system get ds volcano-device-plugin -o jsonpath='{.status.desiredNumberScheduled}'" 2>/dev/null || echo "?"); cap=$(node_vgpu vgpu-number)
  [ "$desired" = 0 ] && [ "$cap" = 0 ] && result PASS "without gpu=on the Flux-delivered plugin runs nowhere" "DaemonSet desired 0, node advertises no vGPU" || result FAIL "withheld without gpu=on" "desired $desired, vgpu-number $cap"

  # 4. the deliberate step: gpu=on exposes the allow-list only (the function's post-renderer ran inside Flux's helm-controller)
  T "$KUBECTL_T label nodes --all gpu=on --overwrite" >/dev/null
  local want=$((nallow * 10)) res; res=$(wait_vgpu vgpu-number "$want")
  [ "$res" = "$want" ] && result PASS "gpu=on set: the node advertises $res vGPU slices = the allow-list only" || result FAIL "gpu=on with the allow-list" "advertises $res vGPU slices, wanted $want"
  T "$KUBECTL_T -n kube-system exec ds/volcano-device-plugin -c volcano-device-plugin -- nvidia-smi -L 2>&1 | head -5" >"$w/sees1.out" 2>&1 || true
  [ "$(grep -c '^GPU [0-9]*:' "$w/sees1.out" || true)" = "$nallow" ] && result PASS "the plugin sees $nallow of $total GPU(s)" || result FAIL "what the plugin sees" "$(tr '\n' ' ' <"$w/sees1.out")"

  # 5. THE PROCEDURE "make the platform see all GPUs": drop the function's post-renderer entry from the HelmRelease
  T "$KUBECTL_T -n kube-system patch helmrelease volcano-vgpu-device-plugin --type=json -p '[{\"op\":\"remove\",\"path\":\"/spec/postRenderers/1\"}]'" >"$w/expose.out" 2>&1 \
    || { result FAIL "removing the allow-list post-renderer" "$(tail -2 "$w/expose.out" | tr '\n' ' ')"; return 0; }
  local all=$((total * 10)); res=$(wait_vgpu vgpu-number "$all")
  [ "$res" = "$all" ] && result PASS "after removing the allow-list entry Flux rolled the plugin: the node advertises $res vGPU slices = all $total GPUs" || result FAIL "exposing all GPUs" "advertises $res vGPU slices, wanted $all"
  T "$KUBECTL_T -n kube-system exec ds/volcano-device-plugin -c volcano-device-plugin -- nvidia-smi -L 2>&1 | head -5" >"$w/sees2.out" 2>&1 || true
  T "$KUBECTL_T get nodes -o json | python3 -c 'import sys,json; a=json.load(sys.stdin)[\"items\"][0][\"metadata\"][\"annotations\"].get(\"volcano.sh/node-vgpu-register\",\"\"); print(len([x for x in a.split(\":\") if x]))'" >"$w/regcount.out" 2>&1 || true
  [ "$(grep -c '^GPU [0-9]*:' "$w/sees2.out" || true)" = "$total" ] && [ "$(tr -d ' \n' <"$w/regcount.out")" = "$total" ] \
    && result PASS "the plugin sees all $total GPUs and registers all of them (what the platform's GPU inventory reads)" || result FAIL "all GPUs registered" "plugin sees: $(tr '\n' ' ' <"$w/sees2.out"); registered: $(cat "$w/regcount.out")"
  # ...and back: re-applying the HelmRelease as the operator rendered it restores the restriction
  T "$KUBECTL_T apply -f -" <"$w/vgpu-helmrelease.restricted.yaml" >"$w/back.out" 2>&1 || true
  res=$(wait_vgpu vgpu-number "$want")
  [ "$res" = "$want" ] && result PASS "re-applying the operator's HelmRelease restores the allow-list: $res vGPU slices" || result FAIL "restoring the allow-list" "advertises $res vGPU slices, wanted $want"

  T 'if [ -f /usr/local/bin/nvidia-smi.simwrap ]; then sudo mv /usr/local/bin/nvidia-smi.simwrap /usr/local/bin/nvidia-smi; fi' >/dev/null 2>&1 || true; FX_SMI=0
  local out; out=$(target_verify || true); echo "$out" >"$w/verify.out"
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host undisturbed with Flux, Volcano and the vGPU plugin running"; else result FAIL "host with Flux and the plugin running" "$(grep -A6 FAIL <<<"$out" | head -12 | tr '\n' ' ')"; fi
  return 0
}

cmd_toolkit_refusal() {
  need_target; guard_mgmt
  say "toolkit refusal: /usr/local/nvidia/toolkit exists WITHOUT nvidia-container-runtime.legacy -> the operator must refuse and leave it alone"
  local real; real=$(real_gpu_uuids | head -"$ALLOW_N" | xargs)
  [ -n "$real" ] || die "the target has no real GPU; the allow-list cannot be built"
  local tk=/usr/local/nvidia/toolkit stash=/root/rehearsal-legacy-stash k3s_moved=0
  # the host as Hallym could be: a toolkit directory that was not made by the toolkit installer (no legacy wrapper)
  T "sudo mkdir -p $stash && sudo mv $tk/nvidia-container-runtime.legacy $stash/ && test ! -e $tk/nvidia-container-runtime.legacy" || { result FAIL "toolkit refusal set-up" "could not hide the legacy wrapper"; return 0; }
  # the leftover k3s kubectl would block the preflight first (the blocked-paths stage tests that); step around it here
  if T 'test -e /usr/local/bin/kubectl'; then T 'sudo mv /usr/local/bin/kubectl /usr/local/bin/kubectl.k3s' && k3s_moved=1; fi
  T "sudo bash /tmp/$SIM snapshot" >/dev/null # the baseline is this host, legacy wrapper hidden
  local before; before=$(T "sudo ls -la --time-style=full-iso $tk | sha256sum; sudo find $tk -type f | wc -l")
  # shellcheck disable=SC2086
  apply_cr "$CR-toolkit" $real
  if wait_until "$CR-toolkit" 1500 '[[ "$phase" == Failed && "${msg,,}" == *refus* ]] || [[ "$phase" == Ready ]]' 600; then
    local m; m=$(status_line "$CR-toolkit")
    if [[ "$m" == Failed* ]] && [[ "${m,,}" == *"nvidia-container-runtime.legacy"* ]]; then
      result PASS "the operator refused to write into the existing toolkit directory" "$(cut -c1-160 <<<"$m")"
    elif [[ "$m" == Ready* ]]; then result FAIL "toolkit refusal" "the install went through although the toolkit directory has no legacy wrapper"
    else result FAIL "toolkit refusal" "Failed, but not for this reason: $(cut -c1-200 <<<"$m")"; fi
  else
    result FAIL "toolkit refusal" "no outcome: $(status_line "$CR-toolkit" | cut -c1-200)"
  fi
  local after; after=$(T "sudo ls -la --time-style=full-iso $tk | sha256sum; sudo find $tk -type f | wc -l")
  [ "$before" = "$after" ] && result PASS "the toolkit directory is exactly as it was (nothing created, nothing changed)" || result FAIL "toolkit directory modified" "before/after differ"
  local d; d=$(T "sudo ls $tk | grep -c 'legacy$' || true")
  [ "$d" = 0 ] && result PASS "no nvidia-container-runtime.legacy placeholder was written" || result FAIL "placeholder written" "$d legacy file(s) now present"
  T "ls /etc/crio/crio.conf.d/9998-nvidia-legacy.conf 2>/dev/null | wc -l" | grep -qx 0 && result PASS "no nvidia-legacy CRI-O handler was registered" || result FAIL "nvidia-legacy handler" "the CRI-O drop-in exists"
  delete_cr "$CR-toolkit" && result PASS "the refused RemoteCluster was deleted" || result FAIL "cleanup of the refused RemoteCluster" "did not disappear"
  local out; out=$(target_verify || true)
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "after the refusal and the teardown the host is the baseline (Docker, NVIDIA toolkit, firewall as before)"; else result FAIL "host after the refusal + teardown" "$(grep FAIL <<<"$out" | head -4)"; echo "$out" >"$RDIR/verify.toolkit.out"; fi
  # put the host back as the other stages expect it
  T "sudo mv $stash/nvidia-container-runtime.legacy $tk/ && sudo rmdir $stash"
  if [ "$k3s_moved" = 1 ]; then T 'sudo mv /usr/local/bin/kubectl.k3s /usr/local/bin/kubectl'; fi
  T "sudo bash /tmp/$SIM snapshot" >/dev/null
}

cmd_blocked_paths() {
  need_target; guard_mgmt
  say "blocked paths: nothing may change on the host"
  local real; real=$(real_gpu_uuids | head -"$ALLOW_N" | xargs)
  [ -n "$real" ] || die "the target has no real GPU; the allow-list cannot be built"
  T "sudo bash /tmp/$SIM snapshot" >/dev/null # a fresh baseline for this stage
  # a busy GPU must block, together with the kubectl leftover
  local saved=("${RT_EXCLUDE[@]:-}"); RT_EXCLUDE=()
  apply_cr "$CR-busy" "$(fake_busy_uuid)"
  RT_EXCLUDE=("${saved[@]}")
  if wait_until "$CR-busy" 240 '[[ "$msg" == *gpu-allowlist-busy* ]]'; then
    result PASS "busy GPU in the allow-list is refused" "$(status_line "$CR-busy" | cut -c1-120)"
    local m; m=$(status_line "$CR-busy")
    [[ "$m" == *kubectl-shadowed* ]] && result PASS "the k3s kubectl leftover is reported in the same preflight" || result FAIL "kubectl-shadowed reported" "$m"
    if [ "${#RT_EXCLUDE[@]}" -gt 0 ]; then
      [[ "$m" == *runtime-runc-collision* ]] && result PASS "a runc owned by Docker's containerd.io is reported (no runtimeExcludePaths in this variant)" || result FAIL "runtime-runc-collision reported" "$m"
    fi
  else
    result FAIL "busy GPU in the allow-list is refused" "$(status_line "$CR-busy")"
  fi
  delete_cr "$CR-busy" || result FAIL "cleanup of the blocked RemoteCluster" "did not disappear"
  local out; out=$(target_verify || true)
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host undisturbed after the blocked attempt"; else result FAIL "host undisturbed after the blocked attempt" "$(grep -A8 FAIL <<<"$out" | head -24)"; echo "$out" > "$RDIR/verify.blocked.out"; fi
}

cmd_install() {
  need_target; guard_mgmt
  local real; real=$(real_gpu_uuids | head -"$ALLOW_N" | xargs)
  [ -n "$real" ] || die "the target has no real GPU; the allow-list cannot be built"
  say "install: allow-list = the target's real GPUs: $real"
  mkdir -p "$RDIR"
  ( while sleep 120; do target_verify > "$RDIR/verify.$(date +%H%M%S).out" 2>&1 || true; done ) & WATCH=$!
  trap 'kill "$WATCH" 2>/dev/null || true' EXIT
  # shellcheck disable=SC2086
  apply_cr "$CR" $real
  note "waiting for the preflight (it re-runs every minute while blocked)"
  if wait_until "$CR" 240 '[[ "$msg" == *kubectl-shadowed* || "$phase" == Ready ]] || { [[ "$phase" == Failed ]] && ! is_blocked_msg "$msg"; }'; then
    if [[ "$(status_line "$CR")" == *kubectl-shadowed* ]]; then
      result PASS "the k3s kubectl leftover blocks the preflight" "before anything was changed"
      if [ "$FIX_KUBECTL" = 1 ]; then
        note "renaming the leftover on the target: /usr/local/bin/kubectl -> kubectl.k3s (the operator re-checks within a minute)"
        T 'sudo mv /usr/local/bin/kubectl /usr/local/bin/kubectl.k3s'
      else
        printf '    waiting for you to fix it (rename /usr/local/bin/kubectl on the target)...\n'
      fi
    else
      result WARN "the k3s kubectl leftover did not block" "$(status_line "$CR" | cut -c1-120)"
    fi
  else
    result FAIL "preflight outcome" "no status within 4 minutes: $(status_line "$CR")"
  fi
  say "provisioning (up to $TIMEOUT_MIN minutes)"
  # Failed with a refusal/drift message is final; a preflight block that does not clear for 7 minutes is too
  rc=0; wait_until "$CR" $((TIMEOUT_MIN * 60)) '[[ "$phase" == Ready ]] || { [[ "$phase" == Failed ]] && ! is_blocked_msg "$msg"; }' 420 || rc=$?
  case "$rc" in
    0) if [ "$(status_line "$CR" | cut -d'|' -f1)" = Ready ]; then result PASS "RemoteCluster is Ready"; else result FAIL "provisioning" "$(status_line "$CR")"; fi ;;
    2) result FAIL "provisioning" "stalled: $(status_line "$CR")" ;;
    *) result FAIL "provisioning" "timed out: $(status_line "$CR")" ;;
  esac
  kill "$WATCH" 2>/dev/null || true
  local bad; bad=$(grep -l "FAIL" "$RDIR"/verify.*.out 2>/dev/null | head -3 | xargs || true)
  if [ -z "$bad" ]; then result PASS "host verified every 2 minutes during the install" "no failing check"; else result FAIL "host verified during the install" "see $bad"; fi
  if grep -qi "SAFETY-DRIFT\|EnvironmentDrift" "$OP_LOG" 2>/dev/null; then result FAIL "drift guard" "fired; see $OP_LOG"; else result PASS "drift guard never fired"; fi
}

cmd_checks() {
  need_target; guard_mgmt
  say "checks"
  local real; real=$(real_gpu_uuids | head -"$ALLOW_N" | xargs | tr ' ' ',')
  local ann; ann=$(T "$KUBECTL_T get nodes -o jsonpath='{.items[0].metadata.annotations.infra\\.dcn\\.ssu\\.ac\\.kr/gpu-allowlist}'" 2>/dev/null || true)
  if [ "$ann" = "$real" ]; then result PASS "node annotation gpu-allowlist = the real GPUs"; else result FAIL "node annotation gpu-allowlist" "got '$ann', want '$real'"; fi
  local pend; pend=$(T "$KUBECTL_T get nodes -o jsonpath='{.items[0].metadata.labels.infra\\.dcn\\.ssu\\.ac\\.kr/gpu-exposure}'" 2>/dev/null || true)
  [ "$pend" = pending ] && result PASS "gpu-exposure=pending" || result FAIL "gpu-exposure label" "got '$pend'"
  local on; on=$(T "$KUBECTL_T get nodes -l gpu=on --no-headers 2>/dev/null | wc -l" || echo "?")
  [ "$on" = 0 ] && result PASS "no node is labelled gpu=on" || result FAIL "gpu=on label" "$on node(s)"
  for _ in $(seq 1 30); do [ -n "$(K get packagevariants.config.porch.kpt.dev -o name 2>/dev/null)" ] && break; sleep 10; done
  local pv; pv=$(K get packagevariants.config.porch.kpt.dev -o name 2>/dev/null | xargs || true)
  if [ -z "$pv" ]; then result WARN "PackageVariants" "none were created (yet)"
  elif ! grep -q 'gpu-operator' <<<"$pv"; then result FAIL "PackageVariants" "gpu-operator-variant was not created: $pv"
  else
    local fn; fn=$(K get packagevariants.config.porch.kpt.dev -o json | jq -r '.items[] | select(.spec.upstream.package=="ml-platform/gpu-operator") | .spec.pipeline.mutators[]?.image' 2>/dev/null | grep -c starlark || true)
    if [ "$fn" = 1 ]; then result PASS "gpu-operator-variant carries the safe-values function" "$pv"; else result FAIL "gpu-operator-variant" "no starlark mutator in its pipeline"; fi
  fi
  local out; out=$(target_verify || true)
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host undisturbed after the install"; else result FAIL "host undisturbed after the install" "$(grep FAIL <<<"$out" | head -4)"; echo "$out" | grep -E "FAIL" -A3 | head -20; fi
  T "$KUBECTL_T get pods -A --no-headers 2>/dev/null | awk '\$4!=\"Running\" && \$4!=\"Completed\"{print \"    not running: \" \$1 \"/\" \$2 \" \" \$4}'" | head -10 || true
}

cmd_gpu_operator() {
  need_target; guard_mgmt
  say "GPU operator: the function the operator emitted, applied to the platform's HelmRelease, installed on the target"
  local fx="$HERE/fixtures/gpu-operator" w="$RDIR/gpu-operator"
  rm -rf "$w"; mkdir -p "$w"
  # 1. the mutator exactly as it sits in the PackageVariant
  K get packagevariants.config.porch.kpt.dev -o json | jq -c '[.items[] | select(.spec.upstream.package=="ml-platform/gpu-operator") | .spec.pipeline.mutators[] | select(.image | contains("starlark"))][0]' >"$w/mutator.json"
  if [ "$(cat "$w/mutator.json")" = null ] || [ ! -s "$w/mutator.json" ]; then result FAIL "starlark mutator" "not found in the PackageVariant"; return 0; fi
  local image; image=$(jq -r .image "$w/mutator.json")
  # 2. run it as kpt does: a ResourceList with the package's HelmRelease, the function config next to it
  python3 - "$fx/helmrelease.yaml" "$w/mutator.json" >"$w/resourcelist.yaml" <<'PY'
import json, sys, yaml
hr = yaml.safe_load(open(sys.argv[1]))
m = json.load(open(sys.argv[2]))
print(yaml.safe_dump({"apiVersion": "config.kubernetes.io/v1", "kind": "ResourceList", "items": [hr],
    "functionConfig": {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": m["configMap"]["name"]}, "data": m["configMap"]}}))
PY
  if ! docker run -i --rm "$image" <"$w/resourcelist.yaml" >"$w/out.yaml" 2>"$w/fn.err"; then result FAIL "starlark function" "$(head -c 300 "$w/fn.err")"; return 0; fi
  python3 -c 'import sys,json,yaml; print(json.dumps(yaml.safe_load(open(sys.argv[1]))["items"][0]["spec"]["values"]))' "$w/out.yaml" >"$w/values.json"
  local c bad=""
  for c in driver toolkit devicePlugin migManager dcgm; do [ "$(jq -r ".$c.enabled" "$w/values.json")" = false ] || bad="$bad $c"; done
  if [ -n "$bad" ]; then result FAIL "safe values" "still enabled:$bad"; return 0; fi
  [ "$(jq -r .dcgmExporter.enabled "$w/values.json")" = true ] && [ "$(jq -r '.cdi.enabled' "$w/values.json")" = true ] \
    && result PASS "function output: driver, toolkit, device plugin, MIG manager, DCGM off; the package's other values kept" \
    || result FAIL "function output" "the package's own values were lost"
  # 3. install exactly that on the target
  local before; before=$(target_verify || true)
  T 'set -e; if [ ! -x /tmp/helm ]; then curl -fsSL https://get.helm.sh/helm-v3.16.4-linux-amd64.tar.gz | tar -xz -C /tmp linux-amd64/helm && mv /tmp/linux-amd64/helm /tmp/helm; fi; /tmp/helm version --short' >"$w/helm.out" 2>&1 || { result FAIL "helm on the target" "$(tail -2 "$w/helm.out")"; return 0; }
  # The simulation's fake nvidia-smi (/usr/local/bin) is a bash script. The NVIDIA runtime mounts the first nvidia-smi on
  # the host's PATH into GPU containers, and the operator's validator image has no bash ("fork/exec /usr/bin/nvidia-smi: no
  # such file"). A real DGX has the real binary there, so it is moved aside for this stage and put back right after.
  T 'if [ -f /usr/local/bin/nvidia-smi ] && head -c2 /usr/local/bin/nvidia-smi | grep -q "#!"; then sudo mv /usr/local/bin/nvidia-smi /usr/local/bin/nvidia-smi.simwrap; fi'
  restore_smi() { T 'if [ -f /usr/local/bin/nvidia-smi.simwrap ]; then sudo mv /usr/local/bin/nvidia-smi.simwrap /usr/local/bin/nvidia-smi; fi' || true; }
  T "$KUBECTL_T create namespace gpu-operator" >/dev/null 2>&1 || true
  T "$KUBECTL_T apply -f -" <"$fx/dcgm-metrics-configmap.yaml" >/dev/null
  T 'cat > /tmp/gpu-operator-values.json' <"$w/values.json"
  local ver; ver=$(python3 -c 'import sys,yaml; print(yaml.safe_load(open(sys.argv[1]))["spec"]["chart"]["spec"]["version"])' "$fx/helmrelease.yaml")
  if ! T "export KUBECONFIG=\$HOME/.kube/config; /tmp/helm repo add nvidia https://helm.ngc.nvidia.com/nvidia >/dev/null && /tmp/helm repo update >/dev/null && /tmp/helm install gpu-operator nvidia/gpu-operator --namespace gpu-operator --version $ver -f /tmp/gpu-operator-values.json --wait=false" >"$w/install.out" 2>&1; then
    restore_smi; result FAIL "helm install gpu-operator" "$(tail -3 "$w/install.out" | tr '\n' ' ')"; return 0
  fi
  result PASS "gpu-operator $ver installed with the function's values"
  note "waiting up to 8 minutes for the ClusterPolicy to become ready (validator, GPU feature discovery, DCGM exporter)..."
  local i cps=""; for i in $(seq 1 48); do
    T "$KUBECTL_T -n gpu-operator get pods --no-headers" >"$w/pods.out" 2>&1 || true
    cps=$(T "$KUBECTL_T get clusterpolicy cluster-policy -o jsonpath='{.status.state}'" 2>/dev/null || true)
    [ "$cps" = ready ] && break
    sleep 10
  done
  sed 's/^/    /' "$w/pods.out"
  # why a pod is not Running: its init/containers' logs (current and previous) and its recent events
  T "$KUBECTL_T -n gpu-operator get pods --no-headers | awk '\$3 !~ /Running|Completed/ {print \$1}' | while read p; do
    echo \"### \$p\"
    $KUBECTL_T -n gpu-operator get pod \$p -o jsonpath='{range .spec.initContainers[*]}{.name}{\"\\n\"}{end}{range .spec.containers[*]}{.name}{\"\\n\"}{end}' | while read c; do
      [ -n \"\$c\" ] || continue
      echo \"--- \$c\"; $KUBECTL_T -n gpu-operator logs \$p -c \$c --tail=12 2>&1 | cut -c1-240; $KUBECTL_T -n gpu-operator logs \$p -c \$c --previous --tail=12 2>&1 | grep -v 'previous terminated container' | cut -c1-240
    done
    $KUBECTL_T -n gpu-operator get events --field-selector involvedObject.name=\$p --no-headers 2>&1 | tail -4 | cut -c1-300
  done" >"$w/diag.out" 2>&1 || true
  sed 's/^/    | /' "$w/diag.out" | head -60
  if grep -E 'nvidia-driver|nvidia-container-toolkit|nvidia-device-plugin|nvidia-mig-manager|nvidia-dcgm-[0-9a-z]|nvidia-vgpu' "$w/pods.out" | grep -v exporter >"$w/forbidden.out"; [ -s "$w/forbidden.out" ]; then
    result FAIL "no driver / toolkit / device plugin / MIG manager pod" "$(tr '\n' ' ' <"$w/forbidden.out")"
  else result PASS "no driver, toolkit, device plugin or MIG manager pod was created"; fi
  local present; present=$(T "$KUBECTL_T get nodes -o jsonpath='{.items[0].metadata.labels.nvidia\\.com/gpu\\.present}'" 2>/dev/null || true)
  [ "$present" = true ] && result PASS "GPU feature discovery labelled the node nvidia.com/gpu.present=true" || result FAIL "nvidia.com/gpu.present" "got '$present'"
  local cnt; cnt=$(grep -c 'dcgm-exporter' "$w/pods.out" || true)
  if grep 'dcgm-exporter' "$w/pods.out" | grep -q Running; then result PASS "DCGM exporter is Running"; else result FAIL "DCGM exporter" "not Running: $(grep dcgm-exporter "$w/pods.out" | head -1)"; fi
  if [ "$cps" = ready ]; then result PASS "ClusterPolicy is ready with the host's driver and toolkit (nothing of the node was replaced)"; else result FAIL "ClusterPolicy" "state '$cps' after 8 minutes"; fi
  local prod; prod=$(T "$KUBECTL_T get nodes -o jsonpath='{.items[0].metadata.labels.nvidia\\.com/cuda\\.driver-version\\.major}'" 2>/dev/null || true)
  if [ -n "$prod" ]; then result PASS "GPU feature discovery labelled the driver version (major $prod)"; else result FAIL "GPU feature discovery" "no nvidia.com/cuda.driver-version.major label"; fi
  # DCGM exporter: metrics of every GPU of the host, the host owners' busy one included (read-only monitoring)
  local dip; dip=$(T "$KUBECTL_T -n gpu-operator get pod -l app=nvidia-dcgm-exporter -o jsonpath='{.items[0].status.podIP}'" 2>/dev/null || true)
  T "curl -s --max-time 15 http://$dip:9400/metrics" >"$w/dcgm.out" 2>&1 || true
  local ng nreal; ng=$(grep -c '^DCGM_FI_DEV_GPU_UTIL{' "$w/dcgm.out" || true); nreal=$(real_gpu_uuids | wc -l)
  grep -E '^DCGM_FI_DEV_(GPU_UTIL|FB_USED|POWER_USAGE)\{' "$w/dcgm.out" | sed -E 's/\{[^}]*(UUID="[^"]*")[^}]*\}/{\1}/' | sed 's/^/    dcgm: /' | head -8
  [ "$ng" -ge "$nreal" ] && [ "$ng" -gt 0 ] && result PASS "the DCGM exporter reports utilisation, memory and power for all $ng GPUs of the host" \
    || result FAIL "DCGM exporter metrics" "$ng GPU series for $nreal GPUs; see $w/dcgm.out"
  if [ -s "$RDIR/gpujob/uuid" ]; then
    local cg util; cg=$(cat "$RDIR/gpujob/uuid"); util=$(grep "^DCGM_FI_DEV_GPU_UTIL{.*$cg" "$w/dcgm.out" | awk '{print $NF}' | head -1)
    if [ -n "$util" ] && awk -v u="$util" 'BEGIN{exit !(u >= 50)}'; then result PASS "DCGM sees the host owners' busy GPU as busy ($util %): monitoring works without gpu=on"
    else result FAIL "DCGM view of the busy GPU" "utilisation '$util' for $cg"; fi
  fi
  T "$KUBECTL_T -n gpu-operator get runtimeclass 2>/dev/null; $KUBECTL_T get runtimeclass --no-headers 2>/dev/null" >"$w/runtimeclass.out" 2>&1 || true
  note "runtime classes now: $(awk '{print $1}' "$w/runtimeclass.out" | xargs)"
  T "$KUBECTL_T -n gpu-operator get clusterpolicy cluster-policy -o jsonpath='{.status.state}'" >"$w/cp.out" 2>&1 || true
  note "ClusterPolicy state: $(cat "$w/cp.out")"
  restore_smi
  local out; out=$(target_verify || true)
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host undisturbed with the GPU operator running"; else result FAIL "host with the GPU operator running" "$(grep FAIL <<<"$out" | head -4)"; fi
  # 4. back out (the rehearsal's own chart; the delete stage then proves the host is the baseline)
  T "export KUBECONFIG=\$HOME/.kube/config; /tmp/helm uninstall gpu-operator -n gpu-operator --wait --timeout 5m; $KUBECTL_T delete namespace gpu-operator --wait=false; rm -f /tmp/gpu-operator-values.json" >"$w/uninstall.out" 2>&1 || true
  note "chart removed again"
}

cmd_vgpu() {
  need_target; guard_mgmt
  say "vGPU: the Volcano vGPU device plugin stays off without gpu=on, and exposes only the allow-list once it is on"
  VGPU_W="$RDIR/vgpu"; rm -rf "$VGPU_W"; mkdir -p "$VGPU_W"
  VGPU_SMI=0; VGPU_RC=0; VGPU_DIR_BEFORE=$(T 'test -e /usr/local/vgpu && echo yes || echo no' 2>/dev/null || echo no)
  vgpu_stage || true
  vgpu_cleanup
}

# whole resource of the node as the kubelet reports it, e.g. volcano.sh/vgpu-number
node_vgpu() { T "$KUBECTL_T get nodes -o json | python3 -c 'import sys,json; a=json.load(sys.stdin)[\"items\"][0][\"status\"][\"allocatable\"]; print(a.get(\"volcano.sh/$1\",0))'" 2>/dev/null || echo "?"; }

wait_vgpu() { # $1 = resource, $2 = wanted value ("any" = any value above 0); echoes the last value seen
  local i v=""; for i in $(seq 1 30); do
    v=$(node_vgpu "$1")
    if [ "$2" = any ]; then [ "$v" != 0 ] && [ "$v" != "?" ] && break; else [ "$v" = "$2" ] && break; fi
    sleep 10
  done
  echo "$v"
}

vgpu_cleanup() {
  local w="$VGPU_W"
  T "export KUBECONFIG=\$HOME/.kube/config
     $KUBECTL_T delete pod vgpu-probe-1 vgpu-probe-2 vgpu-probe-3 -n default --ignore-not-found --wait=false >/dev/null 2>&1
     /tmp/helm uninstall volcano-vgpu-device-plugin -n kube-system --wait --timeout 3m >/dev/null 2>&1
     /tmp/helm uninstall volcano -n volcano-system --wait --timeout 3m >/dev/null 2>&1
     $KUBECTL_T delete namespace volcano-system --wait=false >/dev/null 2>&1
     $KUBECTL_T label nodes --all gpu- >/dev/null 2>&1
     [ -f /tmp/vgpu-rehearsal/created-runtimeclass ] && $KUBECTL_T delete runtimeclass nvidia-legacy --ignore-not-found >/dev/null 2>&1
     rm -rf /tmp/vgpu-rehearsal" >"$w/cleanup.out" 2>&1 || true
  # the plugin's hostPath volumes (DirectoryOrCreate) create /usr/local/vgpu on the host; it is not in the ledger, so a
  # rehearsal that created it removes it again, and the operator's documentation tells the human who labels gpu=on
  if [ "$VGPU_DIR_BEFORE" = no ]; then T 'sudo rm -rf /usr/local/vgpu' >/dev/null 2>&1 || true; fi
  [ "$VGPU_SMI" = 1 ] && T 'if [ -f /usr/local/bin/nvidia-smi.simwrap ]; then sudo mv /usr/local/bin/nvidia-smi.simwrap /usr/local/bin/nvidia-smi; fi' >/dev/null 2>&1 || true
  note "vGPU plugin, Volcano, probe pods, the gpu=on label and the rehearsal's files removed again"
}

vgpu_stage() {
  local fx="$HERE/fixtures" w="$VGPU_W"
  local allow; allow=$(T "$KUBECTL_T get nodes -o jsonpath='{.items[0].metadata.annotations.infra\\.dcn\\.ssu\\.ac\\.kr/gpu-allowlist}'" 2>/dev/null || true)
  if [ -z "$allow" ]; then result FAIL "vGPU stage" "the node has no gpu-allowlist annotation (run the install first)"; return 0; fi
  local total nallow; total=$(real_gpu_uuids | wc -l); nallow=$(tr ',' '\n' <<<"$allow" | grep -c .)
  note "real GPUs on the host: $total; allow-list: $nallow ($allow)"

  # 1. the function the operator put in the PackageVariant, run on the platform's real HelmRelease
  # the operator creates the PackageVariants shortly after the node is Ready: wait for this one (up to 5 minutes)
  local _; for _ in $(seq 1 30); do K get packagevariants.config.porch.kpt.dev -o name 2>/dev/null | grep -q 'volcano-vgpu-device-plugin' && break; sleep 10; done
  K get packagevariants.config.porch.kpt.dev -o json | jq -c '[.items[] | select(.spec.upstream.package=="ml-platform/volcano-vgpu-device-plugin") | .spec.pipeline.mutators[]? | select(.image | contains("starlark"))][0]' >"$w/mutator.json"
  if [ "$(cat "$w/mutator.json")" = null ] || [ ! -s "$w/mutator.json" ]; then result FAIL "vGPU allow-list function" "not found in the volcano-vgpu-device-plugin PackageVariant"; return 0; fi
  local image; image=$(jq -r .image "$w/mutator.json")
  python3 - "$fx/vgpu/helmrelease.yaml" "$w/mutator.json" >"$w/resourcelist.yaml" <<'PY'
import json, sys, yaml
hr = yaml.safe_load(open(sys.argv[1]))
m = json.load(open(sys.argv[2]))
print(yaml.safe_dump({"apiVersion": "config.kubernetes.io/v1", "kind": "ResourceList", "items": [hr],
    "functionConfig": {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": m["configMap"]["name"]}, "data": m["configMap"]}}))
PY
  if ! docker run -i --rm "$image" <"$w/resourcelist.yaml" >"$w/out.yaml" 2>"$w/fn.err"; then result FAIL "vGPU allow-list function" "$(head -c 300 "$w/fn.err")"; return 0; fi
  # Flux applies every postRenderers entry in order; helm's --post-renderer gets the same patches as one kustomization
  # (base = what the package ships, full = base + the function's entry)
  if ! python3 - "$w/out.yaml" "$w" "$allow" <<'PY'
import sys, yaml
d = yaml.safe_load(open(sys.argv[1])); w = sys.argv[2]; allow = sys.argv[3]
pr = d["items"][0]["spec"]["postRenderers"]
def kust(entries):
    p = [x for e in entries for x in e["kustomize"]["patches"]]
    return yaml.safe_dump({"resources": ["resources.yaml"], "patches": [{"target": x["target"], "patch": x["patch"]} for x in p]})
if len(pr) != 2:
    sys.exit("expected the package's post-renderer plus the function's, found %d" % len(pr))
last = pr[-1]["kustomize"]["patches"][0]["patch"]
docs = yaml.safe_load(last)
envs = [(c["name"], e["value"]) for c in docs["spec"]["template"]["spec"]["containers"] for e in c["env"] if e["name"] == "NVIDIA_VISIBLE_DEVICES"]
if sorted(n for n, _ in envs) != ["monitor", "volcano-device-plugin"] or any(v != allow for _, v in envs):
    sys.exit("function output wrong: %r (allow-list %r)" % (envs, allow))
if any(c.get("securityContext", {}).get("privileged") is not False for c in docs["spec"]["template"]["spec"]["containers"]):
    sys.exit("function output wrong: the containers must be taken out of privileged mode")
open(w + "/kustomization.base.yaml", "w").write(kust(pr[:1]))
open(w + "/kustomization.full.yaml", "w").write(kust(pr))
print("ok")
PY
  then result FAIL "vGPU allow-list function output" "see $w/out.yaml"; return 0; fi
  result PASS "function output: NVIDIA_VISIBLE_DEVICES of the plugin and its monitor = the allow-list, the package's own patches kept"

  # 2. what the target needs: the platform's Volcano and plugin charts at their pinned versions
  local vurl vver commit
  vurl=$(python3 -c 'import sys,yaml; print(yaml.safe_load(open(sys.argv[1]))["spec"]["url"])' "$fx/volcano/helmrepository.yaml")
  vver=$(python3 -c 'import sys,yaml; print(yaml.safe_load(open(sys.argv[1]))["spec"]["chart"]["spec"]["version"])' "$fx/volcano/helmrelease.yaml")
  commit=$(python3 -c 'import sys,yaml; print(yaml.safe_load(open(sys.argv[1]))["spec"]["ref"]["commit"])' "$fx/vgpu/gitrepository.yaml")
  python3 -c 'import sys,yaml; print(yaml.safe_load(open(sys.argv[1]))["data"]["values.yaml"])' "$fx/volcano/values.yaml" >"$w/volcano-values.yaml"
  python3 -c 'import sys,yaml; print(yaml.safe_load(open(sys.argv[1]))["data"]["values.yaml"])' "$fx/vgpu/values.yaml" >"$w/plugin-values.yaml"
  if [ ! -d "$RDIR/vgpu-src/.git" ]; then git clone -q https://github.com/Project-HAMi/volcano-vgpu-device-plugin "$RDIR/vgpu-src" >"$w/clone.out" 2>&1 || { result FAIL "vGPU plugin chart" "git clone failed: $(tail -1 "$w/clone.out")"; return 0; }; fi
  git -C "$RDIR/vgpu-src" checkout -q "$commit" >"$w/clone.out" 2>&1 || { result FAIL "vGPU plugin chart" "commit $commit not found"; return 0; }
  tar -C "$RDIR/vgpu-src/deployments/helm" -czf "$w/chart.tgz" volcano-vgpu-device-plugin
  T 'rm -rf /tmp/vgpu-rehearsal && mkdir -p /tmp/vgpu-rehearsal && cd /tmp/vgpu-rehearsal && cat > chart.tgz' <"$w/chart.tgz"
  T 'cd /tmp/vgpu-rehearsal && tar -xzf chart.tgz' || { result FAIL "vGPU plugin chart" "could not unpack on the target"; return 0; }
  local f; for f in volcano-values.yaml plugin-values.yaml kustomization.base.yaml kustomization.full.yaml; do T "cat > /tmp/vgpu-rehearsal/$f" <"$w/$f"; done
  T 'cat > /tmp/vgpu-rehearsal/render.sh && chmod +x /tmp/vgpu-rehearsal/render.sh' <<'EOS'
#!/bin/sh
# helm post-renderer: the kustomize patches Flux would apply (mode file: base or full)
cd /tmp/vgpu-rehearsal || exit 1
cat > resources.yaml
cp "kustomization.$(cat mode).yaml" kustomization.yaml
/usr/bin/kubectl kustomize .
EOS
  T 'set -e; if [ ! -x /tmp/helm ]; then curl -fsSL https://get.helm.sh/helm-v3.16.4-linux-amd64.tar.gz | tar -xz -C /tmp linux-amd64/helm && mv /tmp/linux-amd64/helm /tmp/helm; fi; /tmp/helm version --short' >"$w/helm.out" 2>&1 || { result FAIL "helm on the target" "$(tail -2 "$w/helm.out")"; return 0; }

  # the container runs under the nvidia-legacy runtime class; the GPU operator (a separate stage) normally creates it
  T "if ! $KUBECTL_T get runtimeclass nvidia-legacy >/dev/null 2>&1; then printf 'apiVersion: node.k8s.io/v1\nkind: RuntimeClass\nmetadata:\n  name: nvidia-legacy\nhandler: nvidia-legacy\n' | $KUBECTL_T apply -f - >/dev/null && touch /tmp/vgpu-rehearsal/created-runtimeclass; fi"
  # the simulation's fake nvidia-smi is a bash script that the NVIDIA runtime mounts into GPU containers
  T 'if [ -f /usr/local/bin/nvidia-smi ] && head -c2 /usr/local/bin/nvidia-smi | grep -q "#!"; then sudo mv /usr/local/bin/nvidia-smi /usr/local/bin/nvidia-smi.simwrap; fi'; VGPU_SMI=1

  note "installing Volcano $vver (scheduler, controllers, admission) with the platform's scheduler configuration..."
  if ! T "export KUBECONFIG=\$HOME/.kube/config; /tmp/helm repo add volcano $vurl >/dev/null && /tmp/helm repo update >/dev/null && /tmp/helm install volcano volcano/volcano --namespace volcano-system --create-namespace --version $vver -f /tmp/vgpu-rehearsal/volcano-values.yaml --wait --timeout 8m" >"$w/volcano.out" 2>&1; then
    result FAIL "Volcano $vver" "$(tail -3 "$w/volcano.out" | tr '\n' ' ')"; return 0
  fi
  result PASS "Volcano $vver installed with the platform's values"

  local before; before=$(target_verify || true)
  local plugin_install='export KUBECONFIG=$HOME/.kube/config; cd /tmp/vgpu-rehearsal; /tmp/helm %s volcano-vgpu-device-plugin ./volcano-vgpu-device-plugin --namespace kube-system -f plugin-values.yaml --post-renderer /tmp/vgpu-rehearsal/render.sh'

  # 3. WITHHELD: the operator never sets gpu=on, so the plugin must not start anywhere
  T 'echo base > /tmp/vgpu-rehearsal/mode'
  # shellcheck disable=SC2059
  if ! T "$(printf "$plugin_install" install)" >"$w/plugin.out" 2>&1; then result FAIL "vGPU plugin chart install" "$(tail -3 "$w/plugin.out" | tr '\n' ' ')"; return 0; fi
  sleep 20
  local on desired pods cap
  on=$(T "$KUBECTL_T get nodes -l gpu=on --no-headers 2>/dev/null | wc -l"); desired=$(T "$KUBECTL_T -n kube-system get ds volcano-device-plugin -o jsonpath='{.status.desiredNumberScheduled}'" 2>/dev/null || echo "?")
  pods=$(T "$KUBECTL_T -n kube-system get pods -l name=volcano-device-plugin --no-headers 2>/dev/null | wc -l"); cap=$(node_vgpu vgpu-number)
  if [ "$on" = 0 ] && [ "$desired" = 0 ] && [ "$pods" = 0 ] && [ "$cap" = 0 ]; then
    result PASS "without gpu=on the plugin runs nowhere" "no node labelled, DaemonSet desired 0, no pod, node advertises no vGPU"
  else result FAIL "plugin withheld without gpu=on" "gpu=on nodes $on, desired $desired, pods $pods, vgpu-number $cap"; return 0; fi

  # 4. CONTROL: the package as shipped (no allow-list function) exposes every GPU the host has once gpu=on is set
  T "$KUBECTL_T label nodes --all gpu=on --overwrite" >/dev/null
  note "gpu=on set by hand, the package's own patches only (no allow-list)..."
  local unres; unres=$(wait_vgpu vgpu-number any)
  note "slices advertised without the allow-list: $unres ($total real GPUs x 10 = $((total * 10)))"
  T "$KUBECTL_T -n kube-system get pods -l name=volcano-device-plugin --no-headers" | sed 's/^/    /'
  if [ "$total" -gt "$nallow" ]; then
    [ "$unres" = "$((total * 10))" ] && result PASS "control: without the function the plugin exposes all $total GPUs" "$unres vGPU slices; this is what the function prevents" \
      || result WARN "control run" "expected $((total * 10)) slices, got $unres"
  else note "allow-list = all real GPUs here: the control cannot show a difference (use --allow-gpus 1)"; fi

  # 5. RESTRICTED: the same chart with the operator's function
  T 'echo full > /tmp/vgpu-rehearsal/mode'
  # shellcheck disable=SC2059
  if ! T "$(printf "$plugin_install" upgrade)" >"$w/plugin-upgrade.out" 2>&1; then result FAIL "vGPU plugin chart upgrade with the allow-list" "$(tail -3 "$w/plugin-upgrade.out" | tr '\n' ' ')"; return 0; fi
  T "$KUBECTL_T -n kube-system rollout status ds/volcano-device-plugin --timeout=240s" >"$w/rollout.out" 2>&1 || true
  local want=$((nallow * 10)) res; res=$(wait_vgpu vgpu-number "$want")
  [ "$res" = "$want" ] && result PASS "with the allow-list the plugin exposes only the allow-listed GPU(s)" "$res vGPU slices = $nallow GPU(s) x 10" \
    || result FAIL "allow-list applied to the plugin" "advertises $res vGPU slices, wanted $want"
  note "vgpu-memory (64 MiB units): $(node_vgpu vgpu-memory)"
  T "$KUBECTL_T -n kube-system exec ds/volcano-device-plugin -c volcano-device-plugin -- nvidia-smi -L 2>&1 | head -5" >"$w/plugin-sees.out" 2>&1 || true
  sed 's/^/    plugin sees: /' "$w/plugin-sees.out"
  local sees; sees=$(grep -c '^GPU [0-9]*:' "$w/plugin-sees.out" || true)
  [ "$sees" = "$nallow" ] && result PASS "inside the plugin container NVML sees only the allow-listed GPU(s)" "$sees of $total" \
    || result FAIL "what the plugin sees" "nvidia-smi lists $sees GPU(s), wanted $nallow (a privileged container sees all of them)"
  local priv; priv=$(T "$KUBECTL_T -n kube-system get ds volcano-device-plugin -o jsonpath='{range .spec.template.spec.containers[*]}{.name}={.securityContext.privileged} {end}'" 2>/dev/null || true)
  [[ "$priv" != *true* ]] && result PASS "plugin and monitor are no longer privileged" "$priv" || result FAIL "privileged containers" "$priv"
  T "$KUBECTL_T -n kube-system get pods -l name=volcano-device-plugin --no-headers" | sed 's/^/    /'

  # 6. a workload: it must land on the allow-listed GPU, and a request for more GPUs than allowed must stay pending
  # probe 1: a CUDA program on the allow-listed GPU; probe 2: more GPUs than allowed; probe 3: the same program asking for
  # GPU index 1, which is the host owners' GPU (it must not exist for the platform)
  if ! T 'test -x /raid/workspace/gpuburn/burn' 2>/dev/null; then # built by gpu-job-start in a full run
    T 'sudo mkdir -p /raid/workspace/gpuburn && sudo chown "$(id -u):$(id -g)" /raid/workspace/gpuburn && cat > /raid/workspace/gpuburn/burn.cu' <"$HERE/gpujob/burn.cu"
    T 'sudo docker run --rm -v /raid/workspace/gpuburn:/w docker.io/nvidia/cuda:12.4.1-devel-ubuntu22.04 nvcc -O2 -arch=sm_75 -cudart static -o /w/burn /w/burn.cu' >"$w/nvcc.out" 2>&1 || true
  fi
  local i; for i in 1 2 3; do
    local num=1 dev=0; [ "$i" = 2 ] && num=$((nallow + 1)); [ "$i" = 3 ] && dev=1
    T "$KUBECTL_T apply -f -" >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: vgpu-probe-$i, namespace: default}
spec:
  schedulerName: volcano
  runtimeClassName: nvidia-legacy
  restartPolicy: Never
  volumes:
  - name: burn
    hostPath: {path: /raid/workspace/gpuburn}
  containers:
  - name: c
    image: docker.io/nvidia/cuda:12.4.1-base-ubuntu22.04
    command: ["/opt/burn/burn", "--device", "$dev", "--seconds", "30"]
    volumeMounts: [{name: burn, mountPath: /opt/burn, readOnly: true}]
    resources: {limits: {volcano.sh/vgpu-number: $num, volcano.sh/vgpu-memory: 100}}
EOF
  done
  local ph=""; for i in $(seq 1 30); do
    ph=$(T "$KUBECTL_T get pod vgpu-probe-1 -o jsonpath='{.status.phase}'" 2>/dev/null || true)
    [ "$ph" = Succeeded ] || [ "$ph" = Failed ] && break; sleep 10
  done
  T "$KUBECTL_T logs vgpu-probe-1 2>&1 | tail -6; $KUBECTL_T describe pod vgpu-probe-1 2>&1 | tail -8" >"$w/probe1.out" 2>&1 || true
  sed 's/^/    probe1: /' "$w/probe1.out" | head -14
  local first; first=$(cut -d, -f1 <<<"$allow")
  if [ "$ph" = Succeeded ] && grep -q "visible devices: $nallow" "$w/probe1.out" && grep -q "using device 0: .*$first" "$w/probe1.out" && grep -q "burn: done" "$w/probe1.out"; then
    result PASS "a CUDA workload of the platform ran on the allow-listed GPU and saw exactly $nallow GPU(s)"
  else result FAIL "vGPU workload" "phase '$ph'; see $w/probe1.out"; fi
  local ph3=""; for i in $(seq 1 18); do
    ph3=$(T "$KUBECTL_T get pod vgpu-probe-3 -o jsonpath='{.status.phase}'" 2>/dev/null || true)
    [ "$ph3" = Succeeded ] || [ "$ph3" = Failed ] && break; sleep 10
  done
  T "$KUBECTL_T logs vgpu-probe-3 2>&1 | tail -4" >"$w/probe3.out" 2>&1 || true
  sed 's/^/    probe3: /' "$w/probe3.out"
  if [ "$ph3" = Failed ] && grep -q "invalid device ordinal 1" "$w/probe3.out"; then
    result PASS "a platform workload asking for the host owners' GPU (index 1) gets 'invalid device ordinal': it cannot see it"
  else result FAIL "platform access to the other GPU" "phase '$ph3'; see $w/probe3.out"; fi
  local ph2 node2; ph2=$(T "$KUBECTL_T get pod vgpu-probe-2 -o jsonpath='{.status.phase}'" 2>/dev/null || true)
  node2=$(T "$KUBECTL_T get pod vgpu-probe-2 -o jsonpath='{.spec.nodeName}'" 2>/dev/null || true)
  T "$KUBECTL_T describe pod vgpu-probe-2 2>&1 | tail -6" >"$w/probe2.out" 2>&1 || true
  [ "$ph2" = Pending ] && [ -z "$node2" ] && result PASS "a request for $((nallow + 1)) GPUs (more than the allow-list) stays Pending, the other GPUs are not reachable" \
    || result FAIL "over-allocation" "probe 2 is '$ph2' on node '$node2' (it must stay unscheduled); see $w/probe2.out"

  # the simulation's fake nvidia-smi is one of the protected files: it goes back before the host is checked
  T 'if [ -f /usr/local/bin/nvidia-smi.simwrap ]; then sudo mv /usr/local/bin/nvidia-smi.simwrap /usr/local/bin/nvidia-smi; fi' >/dev/null 2>&1 || true; VGPU_SMI=0
  local out; out=$(target_verify || true)
  echo "$out" >"$w/verify.out"
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host undisturbed with Volcano and the vGPU plugin running"; else result FAIL "host with the vGPU plugin running" "$(grep -A6 FAIL <<<"$out" | head -12 | tr '
' ' ')"; fi
  return 0
}

cmd_delete() {
  need_target; guard_mgmt
  say "deleting the RemoteCluster: the teardown must leave the host as the baseline"
  if delete_cr "$CR"; then result PASS "RemoteCluster deleted"; else result FAIL "RemoteCluster deleted" "still present after 15 minutes"; fi
  local left; left=$(T "systemctl is-active kubelet crio 2>/dev/null | grep -c '^active' || true; ls /etc/kubernetes /var/lib/cnlab-provisioner 2>/dev/null | wc -l" | tr '\n' ' ')
  note "kubelet/crio active, leftover entries in /etc/kubernetes and the ledger dir: $left"
  local out; out=$(target_verify || true)
  if grep -q "RESULT: the host is undisturbed" <<<"$out"; then result PASS "host identical to the baseline after the teardown"; else result FAIL "host after the teardown" "$(grep FAIL <<<"$out" | head -4)"; fi
}

cmd_report() {
  say "result"
  local r pass=0 fail=0
  for r in "${RESULTS[@]:-}"; do
    [ -n "$r" ] || continue
    IFS='|' read -r s n d <<<"$r"
    printf '  %-5s %s %s\n' "$s" "$n" "${d:+($d)}"
    [ "$s" = FAIL ] && fail=$((fail + 1)) || pass=$((pass + 1))
  done
  echo; echo "  $pass passed, $fail failed. Logs: $RDIR (operator.log, target-setup.log, verify.*.out)"
  [ "$fail" -eq 0 ]
}

cmd_all() {
  need_target
  cmd_up
  cmd_target_setup
  cmd_gpu_job_start
  cmd_toolkit_refusal
  cmd_blocked_paths
  cmd_install
  cmd_checks
  cmd_network
  cmd_gpu_operator
  cmd_vgpu
  cmd_flux
  cmd_gpu_job_check "while the platform was installed and its GPU stages ran"
  if [ "$KEEP" = 1 ]; then note "--keep: the RemoteCluster stays installed; delete it with '$0 delete ...'"
  else cmd_delete; cmd_network_after; cmd_gpu_job_check "after the teardown"; cmd_gpu_job_remove; fi
  cmd_report || true
  [ "$KEEP" = 1 ] || cmd_down
  ! printf '%s\n' "${RESULTS[@]}" | grep -q '^FAIL'
}

main() {
  local cmd="${1:-}"; [ $# -eq 0 ] || shift
  mkdir -p "$RDIR"
  parse "$@"
  case "$cmd" in
    all) cmd_all 2>&1 | tee -a "$RDIR/rehearsal.log" ;;
    up) cmd_up ;;
    down) cmd_down ;;
    target-setup) cmd_target_setup ;;
    toolkit-refusal) cmd_toolkit_refusal; cmd_report ;;
    gpu-job-start) cmd_gpu_job_start; cmd_report ;;
    network) cmd_network; cmd_report ;;
    flux) cmd_flux; cmd_report ;;
    network-after) cmd_network_after; cmd_report ;;
    gpu-job-check) cmd_gpu_job_check "now"; cmd_report ;;
    gpu-job-remove) cmd_gpu_job_remove ;;
    blocked-paths) cmd_blocked_paths; cmd_report ;;
    install) cmd_install; cmd_report ;;
    checks) cmd_checks; cmd_report ;;
    gpu-operator) cmd_gpu_operator; cmd_report ;;
    vgpu) cmd_vgpu; cmd_report ;;
    delete) cmd_delete; cmd_report ;;
    verify) need_target; target_verify ;;
    status) guard_mgmt; K get remoteclusters -o wide; tail -20 "$OP_LOG" ;;
    report) cmd_report ;;
    *) awk 'NR>1 && /^#/{sub(/^# ?/,""); print; next} NR>1{exit}' "$0"; exit 2 ;;
  esac
}
main "$@"
