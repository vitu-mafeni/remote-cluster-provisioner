#!/usr/bin/env bash
# simulate-hallym-host.sh - make a THROWAWAY Ubuntu 22.04 VM look like the Hallym
# DGX H200 so the PreserveExisting install (RemoteCluster spec.safety.mode) can be
# rehearsed before it touches the real server, and PROVE afterwards that nothing
# on it was disturbed.
#
#   sudo CNLAB_SIM_CONFIRM=this-is-a-disposable-vm ./simulate-hallym-host.sh setup
#   sudo ./simulate-hallym-host.sh snapshot        # baseline of everything that must not change
#   ... apply the RemoteCluster (see "report") and let the operator run ...
#   sudo ./simulate-hallym-host.sh verify          # exit 0 = host undisturbed
#   sudo ./simulate-hallym-host.sh report          # what the VM imitates, expected preflight, next steps
#   sudo ./simulate-hallym-host.sh teardown        # (or simply destroy the VM)
#
# What it imitates (from the root audit of 2026-11-27):
#   * Docker CE 27.5.1 / containerd 1.7.25, daemon.json with the three NVIDIA runtimes, CDI on,
#     data-root on a separate /raid/workspace filesystem, six running "job" containers
#     (they write a heartbeat every second, so an interruption is measurable), one container
#     publishing 50050-50060, stopped containers, unused volumes, an unused 172.31.0.0/16 bridge;
#   * 8 "GPUs" (nvidia-smi is a stub): GPUs 0,1,4,5,6 busy with the jobs' PIDs, 2,3,7 idle;
#     /usr/local/nvidia/toolkit, /etc/cdi, nvidia-fabricmanager/dcgm/persistenced units;
#   * ufw active, default-deny incoming AND routed, the same rule shape (22 open, 20040 whitelisted,
#     50050:50060, 3306 from one IP, 25 denied), DOCKER-USER rules, fail2ban;
#   * host listeners on 25, 3000, 3306, 5555, 7474, 7687, 9090, 9100; sshd also on 20040;
#   * hostname "linux", timezone Asia/Seoul, no swap, systemd-timesyncd, unattended-upgrades;
#   * k3s leftovers: /etc/rancher/{k3s,node} and a /usr/local/bin/kubectl that behaves like k3s's
#     embedded kubectl (defaults to /etc/rancher/k3s/k3s.yaml and ignores ~/.kube/config).
#
# NEVER run setup/teardown on a real machine: it reconfigures ufw and Docker. It refuses on bare
# metal, on a DGX, when Kubernetes is present, or when Docker already runs containers that are not
# the simulation's. All UUIDs, IP addresses and names of people are fake.
# PHYSICAL SERVER WITH REAL GPUs (hybrid mode, the default when a real nvidia-smi exists):
#   sudo CNLAB_SIM_CONFIRM=this-is-a-disposable-vm SIM_ALLOW_BARE_METAL=1 ./simulate-hallym-host.sh setup
# The real GPUs (up to 3, they must be idle) play the idle GPUs 2, 3 (and 7) of the Hallym host and are what
# the platform may use; the busy GPUs 0, 1, 4, 5, 6 exist only in the nvidia-smi output (a wrapper in
# /usr/local/bin merges them with the real ones and passes everything else through to the real binary; the
# NVML-based consumers such as the device plugin see just the real GPUs). Everything the setup changes is
# backed up first; `restore` undoes it as far as it can (best effort: reinstalling the OS is the sure way).
# Knobs: SIM_REAL_GPUS=0 (never use real GPUs), SIM_KEEP_HOSTNAME=1, SIM_NO_USERS=1, SIM_RAID_SIZE=40G.
set -euo pipefail

STATE="${SIM_STATE_DIR:-/var/lib/cnlab-sim}"
CONFIRM_VALUE="this-is-a-disposable-vm"
NVIDIA_SMI="${SIM_NVIDIA_SMI:-/usr/local/bin/nvidia-smi}"
JOBS_DIR="${SIM_JOBS_DIR:-/raid/workspace/jobs}"
MAX_GAP="${SIM_MAX_GAP:-3}"

say() { printf '==> %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
need_root() { [ "${SIM_TEST:-0}" = 1 ] || [ "$(id -u)" = 0 ] || die "run as root (sudo)"; }

# ---- the simulated GPUs and jobs ------------------------------------------------------------
# index, fake UUID (nvidia-smi -L format), memory MiB
gpu_uuid() { printf 'GPU-00000000-0000-0000-0000-%012d' "$1"; }
# container | gpu index | process name | MiB
JOBS=(
  "sopoong-gpu|0|ollama/llama-server|24042"
  "airlabuniversity-gpu|1|/workspace/opt/env/bin/python|4906"
  "yoko-gpu|4|/workspace/.venvs/liveavatar/bin/python|31856"
  "ykh1030-gpu|5|VLLM::EngineCore|79960"
  "rspark-gpu|6|VLLM::EngineCore|113136"
)
CONTAINERS=(airlabuniversity1-gpu airlabuniversity-gpu yoko-gpu ykh1030-gpu sopoong-gpu rspark-gpu)

# ---------------------------------------------------------------------------------------------
# guards
# ---------------------------------------------------------------------------------------------
guard_gpus() {
  if [ "${SIM_REAL_GPUS:-auto}" = eight ]; then
    local uuid_list compute_apps capabilities mig_modes
    uuid_list=$(/usr/bin/nvidia-smi --query-gpu=uuid --format=csv,noheader) || die "a working NVIDIA driver is required"
    [ "$(printf '%s\n' "$uuid_list" | sort -u | wc -l)" -eq 8 ] || die "expected exactly eight physical GPUs"
    compute_apps=$(/usr/bin/nvidia-smi --query-compute-apps=pid --format=csv,noheader)
    [ -z "$compute_apps" ] || die "this rehearsal needs an idle GPU host"
    capabilities=$(/usr/bin/nvidia-smi --query-gpu=compute_cap --format=csv,noheader)
    awk '$0 !~ /^[0-9]+\.[0-9]+$/ || $0 + 0 < 7.5 {exit 1}' <<< "$capabilities" ||
      die "all GPUs must support CUDA compute capability 7.5 or newer"
    mig_modes=$(/usr/bin/nvidia-smi --query-gpu=mig.mode.current --format=csv,noheader)
    ! grep -Fx 'Enabled' <<< "$mig_modes" >/dev/null || die "disable MIG before this rehearsal"
    return
  fi
  # Real GPUs are welcome (hybrid mode: they play the idle GPUs the platform may use, the busy ones are
  # imitated) as long as nobody is using them. A re-run finds our own wrapper, which is fine.
  if command -v nvidia-smi >/dev/null 2>&1 && ! grep -q 'CNLAB-SIM' "$(command -v nvidia-smi)" 2>/dev/null; then
    [ "${SIM_REAL_GPUS:-auto}" != 0 ] || die "a real nvidia-smi is installed and SIM_REAL_GPUS=0; refusing"
    local real n busy
    real=$(command -v nvidia-smi)
    n=$("$real" --query-gpu=uuid --format=csv,noheader 2>/dev/null | grep -c . || true)
    [ "$n" -le 3 ] || die "this machine has $n GPUs; the simulation supports at most 3 real ones (the Hallym host has 3 idle)"
    busy=$("$real" --query-compute-apps=pid --format=csv,noheader 2>/dev/null | grep -c . || true)
    [ "$busy" -eq 0 ] || [ "${SIM_ALLOW_BUSY_REAL:-0}" = 1 ] || die "the real GPUs are in use ($busy compute process(es)); refusing (SIM_ALLOW_BUSY_REAL=1 overrides)"
  fi
}

guard_disposable() {
  [ "$(id -u)" = 0 ] || die "run as root (sudo)" # SIM_TEST never relaxes the guard of setup/teardown
  [ "${CNLAB_SIM_CONFIRM:-}" = "$CONFIRM_VALUE" ] || die "set CNLAB_SIM_CONFIRM=$CONFIRM_VALUE to confirm that this machine is a disposable VM"
  if [ "${SIM_ALLOW_BARE_METAL:-0}" != 1 ]; then
    v=$(systemd-detect-virt 2>/dev/null || true)
    [ -n "$v" ] && [ "$v" != none ] || die "this is not a virtual machine (systemd-detect-virt: ${v:-none}); refusing"
  fi
  [ ! -e /etc/dgx-release ] || die "/etc/dgx-release exists: this is a DGX; refusing"
  if [ "${SIM_REAL_GPUS:-auto}" = eight ]; then
    ( . /etc/os-release; [ "$ID" = ubuntu ] && [ "$VERSION_ID" = 22.04 ] ) ||
      die "eight-GPU setup requires Ubuntu 22.04"
    ! grep -q 'CNLAB-SIM' /usr/local/bin/nvidia-smi 2>/dev/null ||
      die "remove the old simulated nvidia-smi by rebuilding this disposable VM"
  fi
  guard_gpus
  for u in kubelet crio k3s rke2-server; do
    ! systemctl is-active --quiet "$u" 2>/dev/null || die "$u is running; refusing"
  done
  [ ! -e /etc/kubernetes/admin.conf ] || die "/etc/kubernetes/admin.conf exists; refusing"
  if [ ! -e "$STATE/IS_SIMULATION" ] && command -v docker >/dev/null 2>&1 && [ -n "$(docker ps -q 2>/dev/null || true)" ]; then
    die "Docker already runs containers that are not part of the simulation; refusing"
  fi
}

# ---------------------------------------------------------------------------------------------
# setup
# ---------------------------------------------------------------------------------------------
install_packages() {
  say "installing packages (ufw, fail2ban, python3, Docker CE ${SIM_DOCKER_VER:-27.5.1} / containerd ${SIM_CONTAINERD_VER:-1.7.25})"
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  apt-get install -y -qq ca-certificates curl gnupg ufw fail2ban python3 iproute2 jq util-linux e2fsprogs unattended-upgrades >/dev/null
  if ! command -v docker >/dev/null 2>&1; then
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --batch --yes --dearmor -o /etc/apt/keyrings/docker.gpg
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu jammy stable" > /etc/apt/sources.list.d/docker.list
    apt-get update -qq
    dv="${SIM_DOCKER_VER:-27.5.1}"; cv="${SIM_CONTAINERD_VER:-1.7.25}"
    apt-get install -y -qq "docker-ce=5:${dv}-1~ubuntu.22.04~jammy" "docker-ce-cli=5:${dv}-1~ubuntu.22.04~jammy" \
      "containerd.io=${cv}-1" docker-buildx-plugin docker-compose-plugin >/dev/null
  fi
}

fake_identity() {
  say "hostname linux (FQDN linux.dgx-h100), timezone Asia/Seoul, no swap"
  if [ "${SIM_KEEP_HOSTNAME:-0}" != 1 ]; then
    hostnamectl set-hostname linux
    grep -q 'linux.dgx-h100' /etc/hosts || echo '127.0.1.1 linux.dgx-h100 linux' >> /etc/hosts
  fi
  timedatectl set-timezone Asia/Seoul
  swapoff -a
  sed -i '/ swap / s/^\(.*\)$/#\1/g' /etc/fstab
  systemctl enable --now systemd-timesyncd >/dev/null 2>&1 || true
  systemctl enable unattended-upgrades >/dev/null 2>&1 || true
}

fake_raid() {
  say "a separate /raid/workspace filesystem (loop-mounted ext4 image) with /workspace -> /raid/workspace"
  mkdir -p "$STATE" /raid
  local img="$STATE/raid.img"
  if [ ! -e "$img" ]; then
    truncate -s "${SIM_RAID_SIZE:-40G}" "$img"
    mkfs.ext4 -q -L raid-workspace "$img"
  fi
  mkdir -p /raid/workspace
  if ! mountpoint -q /raid/workspace; then
    grep -q ' /raid/workspace ' /etc/fstab || echo "$img /raid/workspace ext4 loop,defaults,nofail 0 0" >> /etc/fstab
    mount /raid/workspace
  fi
  mkdir -p /raid/cache /raid/graveyard "$JOBS_DIR"
  [ -e /workspace ] || ln -s /raid/workspace /workspace
}

unit_exists() { systemctl cat "$1" >/dev/null 2>&1; }
created() { mkdir -p "$STATE"; printf '%s\n' "$*" >> "$STATE/created"; }

fake_nvidia() {
  say "NVIDIA stack: toolkit directory, CDI spec, nvidia-smi (merged with the real GPUs if there are any), fabricmanager/dcgm/persistenced units"
  local real="" n
  if command -v nvidia-smi >/dev/null 2>&1; then
    if grep -q 'CNLAB-SIM' "$(command -v nvidia-smi)" 2>/dev/null; then real=$(cat "$STATE/real_smi" 2>/dev/null || true); else real=$(command -v nvidia-smi); fi
  fi
  [ "${SIM_REAL_GPUS:-auto}" != 0 ] || real=""
  mkdir -p "$STATE"
  printf '%s' "$real" > "$STATE/real_smi"
  if [ -n "$real" ]; then say "real nvidia-smi found at $real: its GPUs play the idle GPUs, the busy ones are imitated"; else say "no real GPU: all 8 GPUs are imitated"; fi

  mkdir -p /usr/local/nvidia/toolkit /etc/cdi /var/run/cdi /etc/nvidia-container-runtime
  for n in nvidia-container-runtime nvidia-container-runtime.cdi nvidia-container-runtime.legacy; do
    if [ ! -e "/usr/local/nvidia/toolkit/$n" ]; then
      printf '#!/bin/sh\n# CNLAB-SIM: stands in for the NVIDIA runtime wrapper\nexec /usr/bin/runc "$@"\n' > "/usr/local/nvidia/toolkit/$n"
      chmod 0755 "/usr/local/nvidia/toolkit/$n"
      created file "/usr/local/nvidia/toolkit/$n"
    fi
  done
  if [ ! -e /etc/nvidia-container-runtime/config.toml ]; then
    printf '[nvidia-container-cli]\nno-cgroups = false\n' > /etc/nvidia-container-runtime/config.toml
    created file /etc/nvidia-container-runtime/config.toml
  fi
  if [ ! -e /etc/cdi/nvidia.yaml ]; then
    cat > /etc/cdi/nvidia.yaml <<'EOF'
cdiVersion: "0.5.0"
kind: nvidia.com/gpu
devices:
  - name: "0"
    containerEdits: {}
EOF
    created file /etc/cdi/nvidia.yaml
  fi
  write_gpu_state
  write_nvidia_smi_stub "$NVIDIA_SMI"
  created file "$NVIDIA_SMI"
  fake_nvidia_services
}

fake_nvidia_services() {
  local u
  for u in nvidia-fabricmanager nvidia-dcgm nvidia-persistenced; do
    if unit_exists "$u.service"; then say "$u.service already exists on this machine: left as it is"; continue; fi
    cat > "/etc/systemd/system/$u.service" <<EOF
[Unit]
Description=CNLAB-SIM stand-in for $u
[Service]
ExecStart=/bin/sleep infinity
Restart=always
[Install]
WantedBy=multi-user.target
EOF
    created unit "$u.service"
    systemctl daemon-reload
    systemctl enable --now "$u" >/dev/null 2>&1
  done
}

setup_real_nvidia() {
  say "installing the real NVIDIA Container Toolkit and creating CDI devices"
  if [ ! -x /usr/bin/nvidia-ctk ] || [ ! -x /usr/bin/nvidia-container-runtime ]; then
    install -d -m 0755 /etc/apt/keyrings
    curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey |
      gpg --batch --yes --dearmor -o /etc/apt/keyrings/nvidia-container-toolkit.gpg
    curl -fsSL https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list |
      sed 's|^deb https://|deb [signed-by=/etc/apt/keyrings/nvidia-container-toolkit.gpg] https://|'         > /etc/apt/sources.list.d/nvidia-container-toolkit.list
    apt-get update -qq
    apt-get install -y -qq nvidia-container-toolkit >/dev/null
  fi

  local toolkit=/usr/local/nvidia/toolkit runtime mode config
  install -d -m 0755 "$toolkit" /etc/cdi /var/run/cdi
  for runtime in nvidia-ctk nvidia-cdi-hook; do
    [ -x "/usr/bin/$runtime" ] || die "NVIDIA Container Toolkit is missing /usr/bin/$runtime"
    ln -sfn "/usr/bin/$runtime" "$toolkit/$runtime"
    created file "$toolkit/$runtime"
  done
  for mode in cdi legacy; do
    config="$toolkit/config-$mode.toml"
    if [ -r /etc/nvidia-container-runtime/config.toml ]; then
      cp /etc/nvidia-container-runtime/config.toml "$config"
    else
      : > "$config"
    fi
    /usr/bin/nvidia-ctk config --config-file="$config" --in-place       --set "nvidia-container-runtime.mode=$mode"       --set 'nvidia-container-runtime.modes.cdi.default-kind=management.nvidia.com/gpu'
    printf '#!/bin/sh
export NVIDIA_CTK_CONFIG_FILE_PATH="%s"
exec /usr/bin/nvidia-container-runtime "$@"
'       "$config" > "$toolkit/nvidia-container-runtime.$mode"
    chmod 0755 "$toolkit/nvidia-container-runtime.$mode"
    created file "$config"
    created file "$toolkit/nvidia-container-runtime.$mode"
  done
  ln -sfn nvidia-container-runtime.cdi "$toolkit/nvidia-container-runtime"
  created file "$toolkit/nvidia-container-runtime"

  # A single persistent spec avoids the packaged refresh service publishing the same names.
  if unit_exists nvidia-cdi-refresh.path; then systemctl disable --now nvidia-cdi-refresh.path; fi
  if unit_exists nvidia-cdi-refresh.service; then systemctl stop nvidia-cdi-refresh.service; fi
  if [ -e /var/run/cdi/nvidia.yaml ]; then mv /var/run/cdi/nvidia.yaml "$STATE/backup/automatic-nvidia.yaml"; fi
  PATH=/usr/sbin:/usr/bin:/sbin:/bin /usr/bin/nvidia-ctk cdi generate \
    --device-name-strategy=uuid --output=/etc/cdi/nvidia.yaml
  created file /etc/cdi/nvidia.yaml
  grep -Eq '^[[:space:]]+containerPath: /usr/bin/nvidia-smi$' /etc/cdi/nvidia.yaml ||
    die "the generated CDI spec is missing the real nvidia-smi mount"
  sed 's|^kind: nvidia.com/gpu$|kind: management.nvidia.com/gpu|' /etc/cdi/nvidia.yaml > /etc/cdi/hallym-management.yaml
  created file /etc/cdi/hallym-management.yaml
  local devices uuid gpu_uuids
  devices=$(/usr/bin/nvidia-ctk cdi list)
  grep -Fx 'management.nvidia.com/gpu=all' <<< "$devices" >/dev/null ||
    die "the management CDI alias was not published"
  gpu_uuids=$(/usr/bin/nvidia-smi --query-gpu=uuid --format=csv,noheader)
  while IFS= read -r uuid; do
    grep -Fx "nvidia.com/gpu=$uuid" <<< "$devices" >/dev/null ||
      die "CDI did not publish the workload device for $uuid"
  done <<< "$gpu_uuids"
  fake_nvidia_services
}

write_gpu_state() {
  mkdir -p "$STATE"
  : > "$STATE/gpus.csv"
  local real="" idle=(2 3 7) i n=0 ri ru rn rm
  real=$(cat "$STATE/real_smi" 2>/dev/null || true)
  local reals=()
  if [ -n "$real" ]; then
    while IFS=, read -r ri ru rn rm; do reals+=("$ri|$ru|$rn|$rm"); done < <("$real" --query-gpu=index,uuid,name,memory.total --format=csv,noheader,nounits 2>/dev/null | sed 's/, /,/g')
  fi
  # the real (idle) GPUs take the Hallym indices 2, 3, 7; every other index is imitated
  for i in 0 1 2 3 4 5 6 7; do
    if [[ " ${idle[*]} " == *" $i "* ]] && [ "$n" -lt "${#reals[@]}" ]; then
      IFS='|' read -r ri ru rn rm <<<"${reals[$n]}"
      printf '%s,%s,%s,%s,real:%s\n' "$i" "$ru" "$rn" "$rm" "$ri" >> "$STATE/gpus.csv"
      n=$((n + 1))
    else
      printf '%s,%s,NVIDIA H200,143771,fake\n' "$i" "$(gpu_uuid "$i")" >> "$STATE/gpus.csv"
    fi
  done
  : > "$STATE/gpu_jobs.csv"
  local j c g p m
  for j in "${JOBS[@]}"; do IFS='|' read -r c g p m <<<"$j"; printf '%s,%s,%s,%s\n' "$c" "$g" "$p" "$m" >> "$STATE/gpu_jobs.csv"; done
}

# nvidia-smi stub. Supports exactly what the provisioner and its audit use. PIDs of busy GPUs are the
# PIDs of the job containers ($STATE/pids "container pid" lines override docker, for tests).
write_nvidia_smi_stub() {
  local path="$1" state="${2:-$STATE}"
  cat > "$path" <<EOF
#!/bin/bash
# CNLAB-SIM: nvidia-smi of the simulated Hallym DGX. The busy GPUs are imitated (their PIDs are the PIDs of the
# job containers); real GPUs, if any, are merged in and every other command goes to the real binary. State: $state
S="$state"
REAL=\$(cat "\$S/real_smi" 2>/dev/null)
pid_of() {
  if [ -r "\$S/pids" ] && grep -q "^\$1 " "\$S/pids"; then awk -v c="\$1" '\$1==c{print \$2}' "\$S/pids"; return; fi
  # the real nvidia-smi lists every process to every user: look the PID up with sudo when this user is not in the docker group
  local p; p=\$(docker inspect -f '{{.State.Pid}}' "\$1" 2>/dev/null | head -1)
  case "\$p" in ''|*[!0-9]*) p=\$(sudo -n docker inspect -f '{{.State.Pid}}' "\$1" 2>/dev/null | head -1);; esac
  case "\$p" in ''|*[!0-9]*) echo 0;; *) echo "\$p";; esac
}
uuid_of() { awk -F, -v i="\$1" '\$1==i{print \$2}' "\$S/gpus.csv"; }
apps() {
  while IFS=, read -r c g p m; do
    pid=\$(pid_of "\$c"); [ "\${pid:-0}" != 0 ] || continue
    printf '%s, %s, %s, %s MiB\n' "\$(uuid_of "\$g")" "\$pid" "\$p" "\$m"
  done < "\$S/gpu_jobs.csv"
}
query_gpu() {
  IFS=, read -ra f <<<"\$1"
  while IFS=, read -r i u n mem kind; do
    row=()
    for k in "\${f[@]}"; do
      if [ "\${kind%%:*}" = real ]; then
        case "\$k" in
          index) v="\$i";;
          *) v=\$("\$REAL" -i "\${kind#real:}" --query-gpu="\$k" --format=csv,noheader 2>/dev/null | head -1);;
        esac
      else
        case "\$k" in
          index) v="\$i";; uuid) v="\$u";; name) v="\$n";; memory.total) v="\$mem MiB";;
          mig.mode.current) v="Disabled";; persistence_mode) v="Enabled";; driver_version) v="580.159.03";;
          *) v="N/A";;
        esac
      fi
      row+=("\$v")
    done
    (IFS=,; printf '%s\n' "\${row[*]}" | sed 's/,/, /g')
  done < "\$S/gpus.csv"
}
case "\$*" in
  *"--query-gpu="*)
    q=\$(printf '%s' "\$*" | sed -n 's/.*--query-gpu=\([^ ]*\).*/\1/p'); query_gpu "\$q" ;;
  *"--query-compute-apps="*)
    apps | awk -F', ' -v want="\$(printf '%s' "\$*" | sed -n 's/.*--query-compute-apps=\([^ ]*\).*/\1/p')" '
      BEGIN{n=split(want,w,",")}
      {m["gpu_uuid"]=\$1; m["pid"]=\$2; m["process_name"]=\$3; m["used_gpu_memory"]=\$4; o=""; for(i=1;i<=n;i++){o=o (i>1?", ":"") m[w[i]]} print o}'
    [ -z "\$REAL" ] || "\$REAL" "\$@" ;;
  "-L"|"--list-gpus")
    while IFS=, read -r i u n mem kind; do
      if [ "\${kind%%:*}" = real ]; then "\$REAL" -L | sed -n "\$(( \${kind#real:} + 1 ))p" | sed "s/^GPU [0-9]*:/GPU \$i:/"
      else printf 'GPU %s: %s (UUID: %s)\n' "\$i" "\$n" "\$u"; fi
    done < "\$S/gpus.csv" ;;
  *)
    if [ -n "\$REAL" ]; then exec "\$REAL" "\$@"; fi
    echo "CNLAB-SIM nvidia-smi (driver 580.159.03, CUDA 13.0)"
    while IFS=, read -r i u n mem kind; do printf '| %s | %s | %s MiB |\n' "\$i" "\$n" "\$mem"; done < "\$S/gpus.csv"
    echo "Processes:"; apps ;;
esac
EOF
  chmod 0755 "$path"
}

fake_listeners() {
  say "host listeners (25, 3000, 3306, 7474, 7687, 9090, 9100 on all addresses; 5555, 8000, 8081 on loopback), sshd also on 20040"
  mkdir -p /usr/local/lib/cnlab-sim
  cat > /usr/local/lib/cnlab-sim/listeners.py <<'EOF'
import socket, threading, time
def serve(host, port):
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind((host, port)); s.listen(64)
    except OSError:
        return  # the machine already has a service on this port: leave it to its owner
    while True:
        c, _ = s.accept(); c.close()
for host, ports in (("0.0.0.0", (25, 3000, 3306, 7474, 7687, 9090, 9100)), ("127.0.0.1", (5555, 8000, 8081, 1883))):
    for p in ports:
        threading.Thread(target=serve, args=(host, p), daemon=True).start()
while True:
    time.sleep(3600)
EOF
  cat > /etc/systemd/system/cnlab-sim-listeners.service <<'EOF'
[Unit]
Description=CNLAB-SIM host listeners (ports the real host already uses)
[Service]
ExecStart=/usr/bin/python3 /usr/local/lib/cnlab-sim/listeners.py
Restart=always
[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now cnlab-sim-listeners >/dev/null 2>&1
  mkdir -p /etc/ssh/sshd_config.d
  printf 'Port 22\nPort 20040\n' > /etc/ssh/sshd_config.d/99-cnlab-sim.conf
  sshd -t || die "sshd configuration is invalid"
  systemctl restart ssh
}

fake_docker() {
  say "Docker daemon.json like the host (3 NVIDIA runtimes, CDI, iptables, data-root on /raid/workspace)"
  mkdir -p /etc/docker /raid/workspace/docker
  cat > /etc/docker/daemon.json <<'EOF'
{
    "features": {
        "cdi": true
    },
    "iptables": true,
    "data-root": "/raid/workspace/docker",
    "runtimes": {
        "nvidia": {
            "args": [],
            "path": "/usr/local/nvidia/toolkit/nvidia-container-runtime"
        },
        "nvidia-cdi": {
            "args": [],
            "path": "/usr/local/nvidia/toolkit/nvidia-container-runtime.cdi"
        },
        "nvidia-legacy": {
            "args": [],
            "path": "/usr/local/nvidia/toolkit/nvidia-container-runtime.legacy"
        }
    }
}
EOF
  systemctl enable docker >/dev/null 2>&1
  systemctl restart docker
  for _ in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 1; done
  docker info >/dev/null 2>&1 || die "Docker did not start"
}

fake_firewall() {
  say "ufw: default deny incoming + routed, the audit's rule shape (fake documentation addresses), DOCKER-USER rules, fail2ban"
  ufw --force reset >/dev/null
  ufw default deny incoming >/dev/null
  ufw default allow outgoing >/dev/null
  ufw default deny routed >/dev/null
  ufw allow 22/tcp >/dev/null
  ufw allow 50050:50060/tcp >/dev/null
  ufw allow from 198.51.100.10 to any port 3306 proto tcp comment 'mysql-only-198.51.100.10' >/dev/null
  local ip
  for ip in 203.0.113.11 203.0.113.21 203.0.113.22 198.51.100.31 198.51.100.32 203.0.113.41; do
    ufw allow from "$ip" to any port 20040 proto tcp comment "ssh-$ip" >/dev/null
  done
  ufw allow from 198.51.100.31 to any port 50051:50060 proto tcp >/dev/null
  ufw allow from 198.51.100.32 to any port 50051:50060 proto tcp >/dev/null
  ufw deny 25/tcp comment 'smtp-inbound-closed' >/dev/null
  cat > /etc/systemd/system/cnlab-sim-docker-user.service <<'EOF'
[Unit]
Description=CNLAB-SIM DOCKER-USER rules (restrict the published 50051-50060 to two PCs)
After=docker.service
Requires=docker.service
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash -c 'iptables -N DOCKER-USER 2>/dev/null || true; iptables -F DOCKER-USER; \
  iptables -A DOCKER-USER -s 198.51.100.31 -p tcp --dport 50051:50060 -j ACCEPT; \
  iptables -A DOCKER-USER -s 198.51.100.32 -p tcp --dport 50051:50060 -j ACCEPT; \
  iptables -A DOCKER-USER -p tcp --dport 50051:50060 -j DROP; iptables -A DOCKER-USER -j RETURN'
[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now cnlab-sim-docker-user >/dev/null 2>&1
  systemctl enable --now fail2ban >/dev/null 2>&1 || true
  ufw --force enable >/dev/null
}

fake_workloads() {
  say "six running job containers (heartbeat every second), stopped containers and unused volumes, an unused bridge"
  docker pull -q ubuntu:22.04 >/dev/null
  local c
  for c in "${CONTAINERS[@]}"; do
    docker rm -f "$c" >/dev/null 2>&1 || true
    local ports=()
    [ "$c" = yoko-gpu ] && ports=(-p 50050-50060:50050-50060)
    docker run -d --name "$c" --restart unless-stopped "${ports[@]}" -v "$JOBS_DIR:/jobs" ubuntu:22.04 \
      bash -c "while :; do date +%s >> /jobs/$c.hb; sleep 1; done" >/dev/null
  done
  # the audit had 37 stopped containers and 16 unused volumes that must never be pruned
  local i
  for i in 1 2 3 4 5; do
    docker rm -f "sim-stopped-$i" >/dev/null 2>&1 || true
    docker create --name "sim-stopped-$i" ubuntu:22.04 true >/dev/null
  done
  for i in 1 2 3; do
    docker volume create "sim-volume-$i" >/dev/null
    docker run --rm -v "sim-volume-$i:/data" ubuntu:22.04 bash -c "echo user data $i > /data/keep" >/dev/null
  done
  docker network inspect sim-bridge >/dev/null 2>&1 || docker network create --subnet 172.31.0.0/16 sim-bridge >/dev/null
}

fake_k3s_remnants() {
  say "k3s leftovers: /etc/rancher/{k3s,node} and a kubectl that behaves like k3s's embedded one"
  mkdir -p /etc/rancher/k3s /etc/rancher/node
  echo fake-node-password > /etc/rancher/node/password
  write_k3s_stub /usr/local/bin/k3s
  ln -sf k3s /usr/local/bin/kubectl # like k3s: kubectl is a link to the multi-call k3s binary
}

# Imitation of the k3s multi-call binary. Invoked as kubectl: with KUBECONFIG unset it uses
# /etc/rancher/k3s/k3s.yaml (and warns when unreadable) and never looks at ~/.kube/config. It hands
# over to a real kubectl only when one is installed in /usr/bin (CNLAB_SIM_REAL_KUBECTL for tests).
write_k3s_stub() {
  cat > "$1" <<'EOF'
#!/bin/bash
# CNLAB-SIM: imitation of the k3s binary (kubectl is a link to it)
[ "$(basename "$0")" = kubectl ] || { echo "k3s version v1.33.6+k3s1 (imitation)"; exit 0; }
if [ -z "${KUBECONFIG:-}" ]; then
  export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
  [ -r "$KUBECONFIG" ] || echo 'time="2026-11-27T17:31:20+09:00" level=warning msg="Unable to read /etc/rancher/k3s/k3s.yaml, please start server with --write-kubeconfig-mode or --write-kubeconfig-group to modify kube config permissions"' >&2
fi
REAL="${CNLAB_SIM_REAL_KUBECTL:-/usr/bin/kubectl}"
if [ -x "$REAL" ]; then exec "$REAL" "$@"; fi
if [ "${1:-}" = version ]; then printf 'Client Version: v1.33.6+k3s1\nKustomize Version: v5.6.0\n'; exit 0; fi
echo "The connection to the server localhost:8080 was refused - did you specify the right host or port?" >&2
exit 1
EOF
  chmod 0755 "$1"
}

fake_kernel_state() {
  say "kernel state like the host: br_netfilter not loaded"
  # modprobe -r br_netfilter also unloads the bridge module it depends on, and that deletes every bridge device (docker0,
  # br-*): the containers keep running but lose their network. Only unload it when no bridge exists.
  if lsmod | grep -q '^br_netfilter'; then
    if [ -n "$(ip -br link show type bridge 2>/dev/null)" ]; then
      say "bridges exist (Docker's): br_netfilter stays loaded, unloading it would delete them"
    else
      modprobe -r br_netfilter 2>/dev/null || say "br_netfilter is loaded and in use (the host had it unloaded)"
    fi
  fi
}

backup_state() {
  local b="$STATE/backup"
  [ ! -e "$b/done" ] || return 0
  say "backing up what the setup changes in $b"
  mkdir -p "$b"
  tar -C / -czf "$b/etc.tgz" --ignore-failed-read etc/ufw etc/default/ufw etc/docker etc/ssh etc/fstab etc/hosts etc/hostname etc/containerd etc/cdi etc/nvidia-container-runtime usr/local/nvidia/toolkit 2>/dev/null || true
  iptables-save > "$b/iptables.rules" 2>/dev/null || true
  ufw status verbose > "$b/ufw.status" 2>/dev/null || true
  hostname > "$b/hostname"
  timedatectl show -p Timezone --value > "$b/timezone" 2>/dev/null || true
  getent passwd | cut -d: -f1 | sort > "$b/users"
  swapon --noheadings > "$b/swap" 2>/dev/null || true
  touch "$b/done"
}

fake_users() {
  [ "${SIM_NO_USERS:-0}" != 1 ] || return 0
  say "the 11 accounts of the host (sudo: dgxadmin renige repairor aiedu; docker: renige ykh1030 rspark yoko)"
  local u
  for u in dgxadmin renige repairor aiedu ykh1030 rspark yoko sopoong airlabuniversity yjg airlabuniversity1; do
    id "$u" >/dev/null 2>&1 && continue
    useradd -m -s /bin/bash "$u" && passwd -l "$u" >/dev/null 2>&1 && created user "$u"
  done
  for u in dgxadmin renige repairor aiedu; do usermod -aG sudo "$u" 2>/dev/null || true; done
  for u in renige ykh1030 rspark yoko; do usermod -aG docker "$u" 2>/dev/null || true; done
}

cmd_restore() {
  [ "$(id -u)" = 0 ] || die "run as root (sudo)"
  [ "${CNLAB_SIM_CONFIRM:-}" = "$CONFIRM_VALUE" ] || die "set CNLAB_SIM_CONFIRM=$CONFIRM_VALUE"
  [ -e "$STATE/backup/done" ] || die "no backup in $STATE/backup: nothing to restore from"
  say "undoing the simulation (best effort; reinstalling the OS is the sure way)"
  local c u f
  for c in "${CONTAINERS[@]}" sim-stopped-1 sim-stopped-2 sim-stopped-3 sim-stopped-4 sim-stopped-5; do docker rm -f "$c" >/dev/null 2>&1 || true; done
  docker volume rm sim-volume-1 sim-volume-2 sim-volume-3 >/dev/null 2>&1 || true
  docker network rm sim-bridge >/dev/null 2>&1 || true
  for u in cnlab-sim-listeners cnlab-sim-docker-user $(grep '^unit ' "$STATE/created" 2>/dev/null | awk '{print $2}' | sed 's/\.service$//'); do
    systemctl disable --now "$u" >/dev/null 2>&1 || true
    rm -f "/etc/systemd/system/$u.service"
  done
  rm -rf /usr/local/lib/cnlab-sim /etc/ssh/sshd_config.d/99-cnlab-sim.conf
  while read -r _ f; do [ -n "$f" ] && rm -f "$f"; done < <(grep '^file ' "$STATE/created" 2>/dev/null || true)
  rm -f /usr/local/bin/k3s; [ "$(readlink /usr/local/bin/kubectl 2>/dev/null)" != k3s ] || rm -f /usr/local/bin/kubectl
  rm -f /etc/rancher/node/password; rmdir /etc/rancher/k3s /etc/rancher/node /etc/rancher 2>/dev/null || true
  systemctl daemon-reload
  # firewall, docker and ssh configuration, fstab, hosts
  ufw --force reset >/dev/null 2>&1 || true
  tar -C / -xzf "$STATE/backup/etc.tgz" 2>/dev/null || true
  if grep -q '^Status: inactive' "$STATE/backup/ufw.status" 2>/dev/null; then ufw --force disable >/dev/null 2>&1 || true; else ufw --force enable >/dev/null 2>&1 || true; fi
  mountpoint -q /raid/workspace && umount /raid/workspace 2>/dev/null || true
  rm -f "$STATE/raid.img"
  while read -r _ u; do [ -n "$u" ] && userdel -r "$u" >/dev/null 2>&1 || true; done < <(grep '^user ' "$STATE/created" 2>/dev/null || true)
  hostnamectl set-hostname "$(cat "$STATE/backup/hostname")" 2>/dev/null || true
  [ ! -s "$STATE/backup/timezone" ] || timedatectl set-timezone "$(cat "$STATE/backup/timezone")" 2>/dev/null || true
  [ ! -s "$STATE/backup/swap" ] || swapon -a 2>/dev/null || true
  systemctl restart docker ssh >/dev/null 2>&1 || true
  rm -rf "$STATE/IS_SIMULATION" "$STATE/snap" "$STATE/current" "$STATE/created"
  say "restored; the backup stays in $STATE/backup"
}

cmd_setup() {
  guard_disposable
  if [ "${SIM_REAL_GPUS:-auto}" = eight ]; then
    [ ! -e "$STATE/backup/done" ] || die "use a fresh disposable VM for eight-GPU setup"
  fi
  mkdir -p "$STATE"
  backup_state
  install_packages
  fake_identity
  fake_raid
  if [ "${SIM_REAL_GPUS:-auto}" = eight ]; then setup_real_nvidia; else fake_nvidia; fi
  fake_listeners
  fake_docker
  fake_firewall
  fake_workloads
  fake_k3s_remnants
  fake_users
  fake_kernel_state
  touch "$STATE/IS_SIMULATION"
  say "setup complete"
  if [ "${SIM_REAL_GPUS:-auto}" != eight ]; then
    cmd_report
    say "next: sudo $0 snapshot"
  fi
}

# ---------------------------------------------------------------------------------------------
# state collection (used by snapshot and verify)
# ---------------------------------------------------------------------------------------------
UNITS=(docker.service docker.socket containerd.service ssh.service nvidia-fabricmanager.service nvidia-dcgm.service
       nvidia-persistenced.service cnlab-sim-listeners.service cnlab-sim-docker-user.service fail2ban.service systemd-timesyncd.service)
FILES=(/etc/docker/daemon.json /etc/containerd/config.toml /etc/nvidia-container-runtime/config.toml
       '/usr/local/nvidia/toolkit/*' '/etc/cdi/*' '/var/run/cdi/*' /usr/bin/runc /usr/bin/containerd /usr/bin/dockerd
       /usr/bin/containerd-shim-runc-v2 /lib/systemd/system/docker.service /lib/systemd/system/docker.socket
       /lib/systemd/system/containerd.service /etc/ufw/before.rules /etc/ufw/before6.rules /etc/ufw/after.rules
       /etc/ufw/after6.rules /etc/ufw/ufw.conf /etc/default/ufw /etc/ssh/sshd_config '/etc/ssh/sshd_config.d/*'
       /usr/local/bin/nvidia-smi /etc/rancher/node/password)

try() { "$@" 2>/dev/null || true; }

collect() {
  local d="$1"
  # Collecting must never abort on a missing tool or an empty pipeline: a missing fact is recorded as
  # empty, which verify then compares like any other.
  set +e +o pipefail
  mkdir -p "$d"
  # Docker: every container, volume, image and network, plus the running containers' start times
  try docker ps -a --no-trunc --format '{{.ID}} {{.Names}} {{.State}}' | sort > "$d/containers.txt"
  : > "$d/running.txt"
  local c
  for c in $(try docker ps -q); do
    try docker inspect -f '{{.Name}} {{.State.StartedAt}} restarts={{.RestartCount}} pid={{.State.Pid}}' "$c" >> "$d/running.txt"
  done
  sort -o "$d/running.txt" "$d/running.txt"
  try docker volume ls -q | sort > "$d/volumes.txt"
  try docker image ls --no-trunc -q | sort -u > "$d/images.txt"
  try docker network ls --format '{{.Name}} {{.Driver}}' | sort > "$d/networks.txt"
  try ip -br link show type bridge | awk '{print $1}' | sort > "$d/bridges.txt"
  try docker ps --format '{{.Names}} {{.Ports}}' | sort > "$d/ports.txt"
  # systemd units: PID and start time must not change
  : > "$d/units.txt"
  local u
  for u in "${UNITS[@]}"; do
    systemctl cat "$u" >/dev/null 2>&1 || continue
    printf '%s active=%s pid=%s since=%s\n' "$u" "$(systemctl is-active "$u" 2>/dev/null || true)" \
      "$(systemctl show -p MainPID --value "$u" 2>/dev/null)" "$(systemctl show -p ActiveEnterTimestampMonotonic --value "$u" 2>/dev/null)" >> "$d/units.txt"
  done
  printf 'unattended-upgrades enabled=%s\n' "$(systemctl is-enabled unattended-upgrades 2>/dev/null || true)" >> "$d/units.txt"
  # protected files
  : > "$d/files.txt"
  local g f
  for g in "${FILES[@]}"; do
    # shellcheck disable=SC2086
    for f in $g; do [ -f "$f" ] && printf '%s %s\n' "$(sha256sum "$f" 2>/dev/null | cut -d' ' -f1)" "$f" >> "$d/files.txt"; done
  done
  sort -o "$d/files.txt" "$d/files.txt"
  # firewall: ufw rules without numbers and without the provisioner's own tagged rules; the iptables
  # chains that decide what reaches the host and the containers
  try ufw status numbered | sed -E 's/^\[ *[0-9]+\] *//' | grep -v 'cnlab-provisioner' | grep -vE '^(Status|To|--|$)' | sort > "$d/ufw.txt"
  try iptables-save | grep -E '^(:INPUT|:FORWARD|-A (INPUT|FORWARD|DOCKER-USER|DOCKER|ufw-user-input) )' | grep -viE 'kube|cilium|cni|cnlab' | sed -E 's/ \[[0-9]+:[0-9]+\]$//' | sort > "$d/iptables.txt"
  # ephemeral listeners (ports 32768+) come and go on their own; the simulated 50050-50060 are fixed
  try ss -Hltn | awk '{n=split($4,a,":"); p=a[n]+0; if (p<32768 || (p>=50050 && p<=50060)) print $4}' | sort -u > "$d/listeners.txt"
  # misc
  {
    printf 'hostname=%s\n' "$(hostname)"
    printf 'timezone=%s\n' "$(try timedatectl show -p Timezone --value)"
    printf 'swap_lines=%s\n' "$(swapon --noheadings 2>/dev/null | wc -l)"
    printf 'chrony_installed=%s\n' "$(dpkg -s chrony >/dev/null 2>&1 && echo yes || echo no)"
    printf 'ip_forward=%s\n' "$(sysctl -n net.ipv4.ip_forward 2>/dev/null)"
    printf 'inotify_instances=%s\n' "$(sysctl -n fs.inotify.max_user_instances 2>/dev/null)"
    printf 'inotify_watches=%s\n' "$(sysctl -n fs.inotify.max_user_watches 2>/dev/null)"
    printf 'br_netfilter=%s\n' "$(lsmod | grep -q '^br_netfilter' && echo loaded || echo not-loaded)"
  } > "$d/misc.txt"
  try dpkg-query -W -f='${Package} ${Version}\n' | sort > "$d/packages.txt"
  { [ -f /etc/exports ] && sort /etc/exports || true; } > "$d/exports.txt"
  sort /etc/fstab > "$d/fstab.txt"
  try "$NVIDIA_SMI" --query-compute-apps=gpu_uuid,process_name,used_gpu_memory --format=csv,noheader | sort > "$d/gpu-apps.txt"
  try "$NVIDIA_SMI" --query-gpu=uuid --format=csv,noheader | sort > "$d/gpu-uuids.txt"
  set -e -o pipefail
}

cmd_snapshot() {
  need_root
  rm -rf "$STATE/snap"
  collect "$STATE/snap"
  date +%s > "$STATE/snap/epoch"
  say "baseline saved in $STATE/snap ($(wc -l < "$STATE/snap/running.txt") running containers, $(wc -l < "$STATE/snap/files.txt") protected files)"
}

# ---------------------------------------------------------------------------------------------
# verify
# ---------------------------------------------------------------------------------------------
FAILS=0
pass() { printf '  PASS  %s\n' "$1"; }
fail() { printf '  FAIL  %s\n' "$1"; [ -z "${2:-}" ] || printf '%s\n' "$2" | sed 's/^/        /'; FAILS=$((FAILS+1)); }
info() { printf '  INFO  %s\n' "$1"; }

# every line of baseline $1 must still be in current $2 (additions are fine)
subset() { local name="$1" b="$2" c="$3" miss; miss=$(grep -Fxvf "$c" "$b" || true); if [ -z "$miss" ]; then pass "$name"; else fail "$name: something that existed is gone or changed" "$miss"; fi; }
exact() { local name="$1" b="$2" c="$3" d; if d=$(diff "$b" "$c"); then pass "$name"; else fail "$name: changed" "$d"; fi; }

cmd_verify() {
  need_root
  [ -d "$STATE/snap" ] || die "no baseline: run '$0 snapshot' before provisioning"
  local cur="$STATE/current" base="$STATE/snap"
  rm -rf "$cur"; collect "$cur"
  say "verifying the host against the baseline taken at $(date -d "@$(cat "$base/epoch")" '+%F %T')"

  echo "Docker workloads"
  exact "containers (IDs, names, states) are identical" "$base/containers.txt" "$cur/containers.txt"
  exact "running containers were never restarted (start time, restart count, PID)" "$base/running.txt" "$cur/running.txt"
  exact "volumes are identical (nothing pruned)" "$base/volumes.txt" "$cur/volumes.txt"
  subset "images are still there" "$base/images.txt" "$cur/images.txt"
  exact "networks are identical" "$base/networks.txt" "$cur/networks.txt"
  exact "published ports are identical" "$base/ports.txt" "$cur/ports.txt"
  local f gap last now since
  now=$(date +%s); since=$(cat "$base/epoch")
  for f in "$JOBS_DIR"/*.hb; do
    [ -e "$f" ] || continue
    read -r gap last < <(awk -v s="$since" '$1>=s{ if (p && $1-p>m) m=$1-p; p=$1 } END{print m+0, p+0}' "$f")
    if [ "${last:-0}" -eq 0 ]; then fail "$(basename "$f" .hb): no heartbeat since the baseline"
    elif [ "$gap" -gt "$MAX_GAP" ]; then fail "$(basename "$f" .hb): the job paused for ${gap}s (max ${MAX_GAP}s)"
    elif [ $((now - last)) -gt "$MAX_GAP" ]; then fail "$(basename "$f" .hb): the job stopped $((now - last))s ago"
    else pass "$(basename "$f" .hb): heartbeat continuous (longest pause ${gap}s)"; fi
  done

  echo "Services and files that must not change"
  exact "docker, containerd, ssh, NVIDIA and listener services: same PID and start time" "$base/units.txt" "$cur/units.txt"
  exact "protected files (daemon.json, toolkit, CDI, runc, unit files, ufw rule files, sshd_config): same content" "$base/files.txt" "$cur/files.txt"
  exact "GPU compute processes unchanged" "$base/gpu-apps.txt" "$cur/gpu-apps.txt"
  exact "GPUs unchanged" "$base/gpu-uuids.txt" "$cur/gpu-uuids.txt"

  echo "Network"
  exact "ufw rules are unchanged (the provisioner's tagged rules are ignored)" "$base/ufw.txt" "$cur/ufw.txt"
  # chain policy lines carry live packet counters (":INPUT DROP [1:1076]"): compare without them
  sed -E 's/ \[[0-9]+:[0-9]+\]$//' "$base/iptables.txt" | sort > "$cur/base-iptables.norm"
  sed -E 's/ \[[0-9]+:[0-9]+\]$//' "$cur/iptables.txt" | sort > "$cur/cur-iptables.norm"
  subset "iptables policies and the INPUT/FORWARD/DOCKER/DOCKER-USER rules are all still there" "$cur/base-iptables.norm" "$cur/cur-iptables.norm"
  subset "every port that listened still listens" "$base/listeners.txt" "$cur/listeners.txt"
  exact "bridge devices (docker0, br-*) are all still there" "$base/bridges.txt" "$cur/bridges.txt"
  if docker run --rm --pull=never ubuntu:22.04 true >/dev/null 2>&1; then pass "a new container can still be started on Docker's default bridge"
  else fail "a new container cannot be started: Docker's bridge network is broken"; fi

  echo "System"
  subset "no package was removed, upgraded or downgraded (additions are fine)" "$base/packages.txt" "$cur/packages.txt"
  subset "/etc/fstab: every original line is intact (additions are fine)" "$base/fstab.txt" "$cur/fstab.txt"
  subset "/etc/exports: every original line is intact (additions are fine)" "$base/exports.txt" "$cur/exports.txt"
  local k
  for k in hostname timezone swap_lines chrony_installed ip_forward; do
    if [ "$(grep "^$k=" "$base/misc.txt")" = "$(grep "^$k=" "$cur/misc.txt")" ]; then pass "$k unchanged"; else fail "$k changed: $(grep "^$k=" "$base/misc.txt") -> $(grep "^$k=" "$cur/misc.txt")"; fi
  done
  for k in inotify_instances inotify_watches; do
    local b c
    b=$(grep "^$k=" "$base/misc.txt" | cut -d= -f2); c=$(grep "^$k=" "$cur/misc.txt" | cut -d= -f2)
    if [ "${c:-0}" -ge "${b:-0}" ]; then pass "$k not lowered ($b -> $c)"; else fail "$k was lowered ($b -> $c)"; fi
  done
  info "br_netfilter: $(grep '^br_netfilter=' "$base/misc.txt" | cut -d= -f2) -> $(grep '^br_netfilter=' "$cur/misc.txt" | cut -d= -f2) (kubeadm needs it; expected to change)"

  echo
  if [ "$FAILS" -eq 0 ]; then say "RESULT: the host is undisturbed"; else say "RESULT: $FAILS check(s) failed"; fi
  [ "$FAILS" -eq 0 ]
}

# ---------------------------------------------------------------------------------------------
cmd_report() {
  local allowlist
  allowlist=$(awk -F, '$1 == 2 || $1 == 3 {printf "%s%s", separator, $2; separator = ", "}' "$STATE/gpus.csv")
  cat <<EOF

What this VM imitates and what to expect
----------------------------------------
GPUs (fake, nvidia-smi -L):
$("$NVIDIA_SMI" -L 2>/dev/null | sed 's/^/  /')
Busy (compute processes): $("$NVIDIA_SMI" --query-compute-apps=gpu_uuid,pid --format=csv,noheader 2>/dev/null | awk -F', ' '{printf "%s ", substr($1,length($1)-11)+0}')  -> busy GPUs 0 1 4 5 6, idle GPUs 2 3 7

Real GPUs (the platform's candidates; empty = everything is imitated):
$(awk -F, '$5 ~ /^real/ {print "  GPU " $1 ": " $2 "  (" $3 ")"}' "$STATE/gpus.csv" 2>/dev/null)

Expected preflight of a PreserveExisting RemoteCluster with gpuAllowList = GPU 2 and 3:
  1. BLOCKED  [kubectl-shadowed]  /usr/local/bin/kubectl is the (imitated) k3s kubectl.
     Remove or rename it on the VM (sudo mv /usr/local/bin/kubectl /usr/local/bin/kubectl.k3s) and the
     preflight passes; this is what must be done on the real host before Wednesday.
  2. WARN     [ufw-active]        pods need ufw rules (or spec.safety.firewall.manage: true).
  3. INFO     [docker-running]    6 running containers.
Allow-listing GPU 4 (a busy GPU) must BLOCK with [gpu-allowlist-busy].

Rehearsal
---------
  1. sudo $0 snapshot
  2. From the management cluster apply the RemoteCluster of config/samples/hallym_remotecluster.yaml (docs/hallym-install.md)
     with spec.host = this VM's IP, the SSH credentials of a sudo user, and
       gpuAllowList: [ $allowlist ]
  3. Watch: kubectl get remotecluster <name> -o jsonpath='{.status.phase}{" "}{.status.message}{"\n"}'
  4. sudo $0 verify          # during and after the install; exit 0 = nothing disturbed
  5. Delete the RemoteCluster, then: sudo $0 verify   (the teardown must leave the host as it was)
  6. Check in the cluster that gpu-operator-variant carries the safe-values function (driver, toolkit, device plugin and MIG manager off) and the node has
       infra.dcn.ssu.ac.kr/gpu-allowlist and gpu-exposure=pending, and NO gpu=on label.
EOF
}

cmd_teardown() {
  guard_disposable
  say "removing the simulated workloads (destroy the VM instead if you can)"
  local c
  for c in "${CONTAINERS[@]}" sim-stopped-1 sim-stopped-2 sim-stopped-3 sim-stopped-4 sim-stopped-5; do docker rm -f "$c" >/dev/null 2>&1 || true; done
  docker volume rm sim-volume-1 sim-volume-2 sim-volume-3 >/dev/null 2>&1 || true
  docker network rm sim-bridge >/dev/null 2>&1 || true
  rm -rf "$STATE/snap" "$STATE/current" "$STATE/IS_SIMULATION"
  say "done; ufw, Docker and the fake services were left in place"
}

case "${1:-}" in
  setup) cmd_setup ;;
  check-setup) guard_disposable ;;
  check-gpus) guard_gpus ;; # read-only preflight before the front end cleans node software
  snapshot) cmd_snapshot ;;
  verify) cmd_verify ;;
  report) cmd_report ;;
  teardown) cmd_teardown ;;
  restore) cmd_restore ;;
  stub-nvidia-smi) write_gpu_state; write_nvidia_smi_stub "${2:?path}" "${3:-$STATE}" ;; # for tests
  stub-k3s) write_k3s_stub "${2:?path}" ;;                                                  # for tests
  *) awk 'NR>1 && /^#/{sub(/^# ?/,""); print; next} NR>1{exit}' "$0"; exit 2 ;;
esac
