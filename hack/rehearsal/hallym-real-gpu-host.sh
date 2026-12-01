#!/usr/bin/env bash
# Run only on the dedicated eight-GPU rehearsal host. No service configuration is changed.
set -euo pipefail
export LC_ALL=C

state=${HALLYM_GPU_STATE:-"$HOME/.local/state/hallym-real-gpu"}
smi=/usr/bin/nvidia-smi
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
devel=docker.io/nvidia/cuda:12.4.1-devel-ubuntu22.04
base=docker.io/nvidia/cuda:12.4.1-base-ubuntu22.04

fail() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
docker() { sudo -n docker "$@"; }
inventory() { "$smi" --query-gpu=uuid --format=csv,noheader | LC_ALL=C sort -u; }
identities() {
  docker inspect --format '{{.Id}} {{.State.Pid}} {{.State.StartedAt}} {{.RestartCount}} {{.State.Running}}' "$@"
}
services() {
  systemctl show docker.service containerd.service ssh.service nvidia-dcgm.service \
    nvidia-persistenced.service -p Id -p MainPID -p ExecMainStartTimestampMonotonic
}
protected_files() {
  local path
  local -a paths=()
  for path in /etc/docker /etc/containerd /etc/cdi /var/run/cdi /etc/nvidia-container-runtime \
    /usr/local/nvidia/toolkit /etc/ufw /etc/ssh/sshd_config /usr/bin/runc; do
    if sudo -n test -e "$path"; then paths+=("$path"); fi
  done
  (("${#paths[@]}">0)) || fail "no protected paths found"
  sudo -n find "${paths[@]}" \
    \( -type f -o -type l \) ! -path /var/run/cdi/k8s.device-plugin.nvidia.com-gpu.json \
    ! -path /etc/ufw/user.rules ! -path /etc/ufw/user6.rules \
    -exec sha256sum -- {} + | LC_ALL=C sort
}
firewall_rules() {
  if command -v ufw >/dev/null 2>&1 || [[ -x /usr/sbin/ufw ]]; then
    sudo -n ufw status numbered |
      sed -E 's/^\[ *[0-9]+\] *//' |
      awk 'NF && $0 !~ /# cnlab-provisioner([[:space:]]|$)/' |
      sort
  fi
}
load_state() {
  [[ -s "$state/research.txt" ]] || fail "no rehearsal in $state"
  mapfile -t research < "$state/research.txt"
  [[ ${#research[@]} = 5 ]] || fail "expected five research UUIDs"
  names=()
  for gpu in "${research[@]}"; do
    [[ "$gpu" =~ ^GPU-[[:xdigit:]-]+$ ]] || fail "invalid stored GPU UUID"
    names+=("hallym-research-$gpu")
  done
}
check_idle() {
  local compute_apps
  compute_apps=$("$smi" --query-compute-apps=gpu_uuid,pid,process_name --format=csv,noheader)
  if [[ -n "$compute_apps" ]]; then
    printf '%s\n' "$compute_apps" >&2
    fail "GPU compute processes are still running"
  fi
  echo 'PASS no GPU compute processes detected'
}

case ${1:-} in
  inventory)
    "$smi" --query-gpu=index,uuid,name,compute_cap --format=csv,noheader
    "$smi" --query-compute-apps=gpu_uuid,pid,process_name --format=csv,noheader
    ;;
  check-idle)
    check_idle
    ;;
  start)
    shift
    if [[ ${1:-} = --indices ]]; then
      shift
      [[ $# = 5 ]] || fail "provide exactly five distinct GPU indices after --indices"
      gpu_map=$("$smi" --query-gpu=index,uuid --format=csv,noheader,nounits)
      selected=()
      for index in "$@"; do
        [[ "$index" =~ ^(0|[1-9][0-9]*)$ ]] || fail "invalid GPU index: $index"
        uuid=$(awk -F ',[[:space:]]*' -v index_value="$index" '$1 == index_value {print $2}' <<< "$gpu_map")
        [[ "$uuid" =~ ^GPU-[[:xdigit:]-]+$ ]] || fail "unknown GPU index: $index"
        selected+=("$uuid")
      done
      set -- "${selected[@]}"
    fi
    [[ $# = 5 ]] || fail "provide five UUIDs, or use start --indices INDEX INDEX INDEX INDEX INDEX"
    [[ ! -e "$state" ]] || fail "state already exists at $state; use a new state directory for a new run"
    [[ $(inventory | wc -l) = 8 ]] || fail "expected exactly eight physical GPUs"
    docker info --format '{{.ServerVersion}}' >/dev/null
    caps=$("$smi" --query-gpu=compute_cap --format=csv,noheader)
    awk '$0 !~ /^[0-9]+\.[0-9]+$/ || $0 + 0 < 7.5 {exit 1}' <<< "$caps" ||
      fail "all GPUs must support CUDA compute capability 7.5 or newer"
    modes=$("$smi" --query-gpu=mig.mode.current --format=csv,noheader)
    if grep -Fx 'Enabled' <<< "$modes" >/dev/null; then fail "disable MIG before this rehearsal"; fi
    check_idle
    for gpu in "$@"; do
      inventory | grep -Fx "$gpu" >/dev/null || fail "unknown GPU $gpu"
      if docker container inspect "hallym-research-$gpu" >/dev/null 2>&1; then
        fail "a container named hallym-research-$gpu already exists"
      fi
    done
    [[ $(printf '%s\n' "$@" | sort -u | wc -l) = 5 ]] || fail "research UUIDs must be distinct"
    mkdir -p "$(dirname "$state")"
    mkdir -m 0755 "$state"
    state=$(realpath "$state")
    printf '%s\n' "$@" | LC_ALL=C sort > "$state/research.txt"
    inventory > "$state/inventory.txt"
    comm -23 "$state/inventory.txt" "$state/research.txt" > "$state/allowed.txt"
    load_state
    cp "$here/gpujob/burn.cu" "$state/burn.cu"
    cp "$here/gpujob/run-research.sh" "$state/run-research.sh"
    docker run --rm --user "$(id -u):$(id -g)" -v "$state:/build" "$devel" nvcc \
      -O2 -arch=compute_75 -code=compute_75 -cudart static -o /build/burn /build/burn.cu
    docker pull "$base" >/dev/null
    check_idle
    started=()
    cleanup_start() {
      local status=$?
      if (( status != 0 && ${#started[@]} > 0 )); then
        printf 'Startup failed. Removing containers created by this attempt; state is retained at %s.\n' "$state" >&2
        for id in "${started[@]}"; do
          docker logs --tail 10 "$id" >&2 || true
          docker container rm -f "$id" >/dev/null || true
        done
      fi
    }
    trap cleanup_start EXIT
    for i in "${!research[@]}"; do
      id=$(docker run -d --name "${names[i]}" --label cnlab.hallym-rehearsal=research \
        --user "$(id -u):$(id -g)" --runtime "${HALLYM_DOCKER_GPU_RUNTIME:-nvidia-legacy}" \
        -e "NVIDIA_VISIBLE_DEVICES=${research[i]}" -v "$state:/rehearsal" "$base" \
        /rehearsal/run-research.sh "${research[i]}" 86400)
      started+=("$id")
    done
    for i in "${!research[@]}"; do
      gpu=${research[i]}
      for attempt in {1..45}; do
        [[ -s "$state/$gpu.hb" ]] && break
        [[ $(docker inspect --format '{{.State.Running}}' "${names[i]}") = true ]] ||
          fail "${names[i]} exited before its first CUDA heartbeat"
        sleep 1
      done
      [[ -s "$state/$gpu.hb" ]] || fail "$gpu produced no CUDA heartbeat; inspect ${names[i]}"
      docker logs "${names[i]}" 2>&1 | grep -Fx 'burn: visible devices: 1' >/dev/null
      docker logs "${names[i]}" 2>&1 | grep -F "$gpu" >/dev/null
    done
    trap - EXIT
    printf 'Research jobs are running. Platform allow-list:\n'
    cat "$state/allowed.txt"
    ;;
  snapshot)
    load_state
    [[ ! -e "$state/baseline.ids" ]] || fail "baseline already exists"
    sudo -n test ! -e /var/run/cdi/k8s.device-plugin.nvidia.com-gpu.json ||
      fail "take the baseline before enabling Volcano"
    protected_files > "$state/baseline.files"
    services > "$state/baseline.services"
    firewall_rules > "$state/baseline.firewall"
    current=$(identities "${names[@]}")
    [[ $(grep -c ' true$' <<< "$current") = 5 ]] || fail "all five research containers must be running"
    printf '%s\n' "$current" > "$state/baseline.ids"
    date +%s > "$state/baseline.epoch"
    ;;
  verify)
    [[ $# = 1 || ( $# = 2 && "$2" = --after-teardown ) ]] || fail 'usage: verify [--after-teardown]'
    load_state
    [[ -s "$state/baseline.epoch" ]] || fail "take the baseline before verifying"
    cdi=/var/run/cdi/k8s.device-plugin.nvidia.com-gpu.json
    if sudo -n test -e "$cdi"; then
      [[ ${2:-} != --after-teardown ]] || fail "Volcano CDI file remains after teardown: $cdi"
      devices=$(sudo -n jq -er '.devices[].name' "$cdi" | sort)
      diff -u "$state/allowed.txt" - <<< "$devices"
    fi
    diff -u "$state/inventory.txt" <(inventory)
    current=$(identities "${names[@]}")
    diff -u "$state/baseline.ids" - <<< "$current"
    current=$(services)
    diff -u "$state/baseline.services" - <<< "$current"
    current=$(protected_files)
    diff -u "$state/baseline.files" - <<< "$current"
    firewall_rules > "$state/current.firewall"
    diff -u "$state/baseline.firewall" "$state/current.firewall"
    now=$(date +%s)
    for gpu in "${research[@]}"; do
      awk -v start="$(cat "$state/baseline.epoch")" -v now="$now" -v max="${HALLYM_MAX_HEARTBEAT_GAP:-5}" '
        $1 >= start { if ((seen && $1-last > max) || (!seen && $1-start > max)) bad=1; last=$1; seen=1 }
        END { exit (!seen || bad || now-last > max) }
      ' "$state/$gpu.hb" || fail "missing or interrupted CUDA heartbeat for $gpu"
      printf 'PASS CUDA heartbeat %s\n' "$gpu"
    done
    ;;
  stop)
    load_state
    for name in "${names[@]}"; do
      if docker container inspect "$name" >/dev/null 2>&1; then
        [[ $(docker inspect --format '{{index .Config.Labels "cnlab.hallym-rehearsal"}}' "$name") = research ]] ||
          fail "refusing to remove an unrelated container: $name"
        docker container rm -f "$name"
      fi
    done
    ;;
  *) fail 'usage: hallym-real-gpu-host.sh inventory | check-idle | start GPU_UUID... | start --indices INDEX... | snapshot | verify [--after-teardown] | stop' ;;
esac
