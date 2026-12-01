#!/usr/bin/env bash
# hallym-node.sh - reproduce the Hallym DGX node environment on a THROW-AWAY Ubuntu 22.04 VM, and prove afterwards that
# an install left it undisturbed. It is the front end of simulate-hallym-host.sh (which holds the details of what is
# imitated) and does what a rehearsal needs around it: checks the VM, removes node software that Hallym does not have,
# runs the setup and takes the baseline.
#
#   ./hallym-node.sh check                     what the VM is and whether it can play the host
#   ./hallym-node.sh setup                     RECONFIGURES the VM (ufw, Docker, sshd, users, a loop-mounted /raid/workspace)
#   ./hallym-node.sh setup --real-eight        configure an idle, disposable VM and start five real GPU jobs
#   ./hallym-node.sh snapshot                  take the baseline again (after you changed the VM on purpose)
#   ./hallym-node.sh verify                    exit 0 = nothing of the host changed since the baseline
#   ./hallym-node.sh report                    what the VM imitates, the expected preflight, next steps
#   ./hallym-node.sh restore                   undo the setup as far as possible (destroying the VM is the sure way)
#
# Run it ON the VM as a sudo user, or from a workstation with the VM's address:
#   ./hallym-node.sh setup --target ubuntu@203.0.113.7 --ssh-key ~/.ssh/id_ed25519 [--ssh-port 22] [--yes]
#
# What the VM becomes (from the root audit of 2026-11-27): Docker CE with the three NVIDIA runtimes and CDI on, data-root on a
# separate /raid/workspace filesystem, six running job containers that write a heartbeat every second (an interruption is
# measurable), stopped containers and unused volumes; eight GPUs in nvidia-smi, of which the VM's REAL GPUs (up to three, idle)
# are the idle ones the platform may use and the rest are stubs; the NVIDIA toolkit directory, nvidia-fabricmanager/dcgm/
# persistenced units; ufw active with default-deny incoming AND routed and the audit's rule shape; host listeners on the audit's
# ports, sshd also on 20040; eleven accounts; k3s leftovers including a /usr/local/bin/kubectl that behaves like k3s's.
#
# NEVER run setup on a machine that matters: it reconfigures ufw and Docker. simulate-hallym-host.sh refuses on a DGX, when
# Kubernetes is present, or when Docker already runs containers that are not the simulation's, and this script asks you to type
# the host name (or pass --yes). Knobs of the simulation pass through the environment: SIM_REAL_GPUS=0 (never use real GPUs),
# SIM_KEEP_HOSTNAME=1 (set here), SIM_NO_USERS=1, SIM_RAID_SIZE=40G.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SIM=simulate-hallym-host.sh
CONFIRM=this-is-a-disposable-vm
TARGET="" KEY="" PORT=22 YES=0 REAL_EIGHT=0 CMD=""

say() { printf '\n==> %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    check|setup|snapshot|verify|report|restore) [ -z "$CMD" ] || die "one command only"; CMD="$1"; shift;;
    --target) TARGET="${2:?}"; shift 2;;
    --ssh-key) KEY="${2:?}"; shift 2;;
    --ssh-port) PORT="${2:?}"; shift 2;;
    --yes) YES=1; shift;;
    --real-eight) REAL_EIGHT=1; shift;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; exit 0;;
    *) die "unknown argument $1 (try --help)";;
  esac
done
[ -n "$CMD" ] || die "a command is required: check | setup | snapshot | verify | report | restore (try --help)"

if [ "$REAL_EIGHT" = 1 ]; then
  [ -z "$TARGET" ] || die "--real-eight runs locally on the disposable VM"
  case "$CMD" in setup|verify) ;; *) die "--real-eight is supported with setup or verify" ;; esac
fi

# ---------------------------------------------------------------------------------------------
# remote mode: copy both scripts to the VM and run this one there
# ---------------------------------------------------------------------------------------------
if [ -n "$TARGET" ]; then
  [ -n "$KEY" ] && [ -r "$KEY" ] || die "--ssh-key FILE (a readable private key) is required with --target"
  host="${TARGET#*@}"
  if [ "$CMD" = setup ] || [ "$CMD" = restore ]; then
    if [ "$YES" != 1 ]; then
      printf 'This RECONFIGURES %s (ufw, Docker, sshd, users, /raid/workspace). It must be a throw-away VM.\nType the address to continue: ' "$TARGET"
      read -r ans; [ "$ans" = "$host" ] || die "not confirmed"
    fi
  fi
  ssh_opts=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -p "$PORT" -i "$KEY")
  scp_opts=(-q -o StrictHostKeyChecking=accept-new -P "$PORT" -i "$KEY")
  ssh "${ssh_opts[@]}" "$TARGET" 'mkdir -p /tmp/hallym-node'
  scp "${scp_opts[@]}" "$HERE/hallym-node.sh" "$HERE/$SIM" "$TARGET:/tmp/hallym-node/"
  ssh "${ssh_opts[@]}" "$TARGET" "sed -i 's/\r\$//' /tmp/hallym-node/*.sh && bash /tmp/hallym-node/hallym-node.sh $CMD --yes"
  exit $?
fi

# ---------------------------------------------------------------------------------------------
# local mode (on the VM)
# ---------------------------------------------------------------------------------------------
[ -r "$HERE/$SIM" ] || die "$SIM is not next to this script ($HERE)"
sim() {
  local mode=auto allow_bare=1
  if [ "$REAL_EIGHT" = 1 ]; then mode=eight; allow_bare=0; fi
  sudo -n env CNLAB_SIM_CONFIRM="$CONFIRM" SIM_ALLOW_BARE_METAL="$allow_bare"     SIM_KEEP_HOSTNAME=1 SIM_REAL_GPUS="$mode" bash "$HERE/$SIM" "$@"
}
need_sudo() { sudo -n true 2>/dev/null || die "passwordless sudo is required (the operator runs sudo without a password too)"; }

confirm() { # $1 = what is about to happen
  [ "$YES" = 1 ] && return 0
  printf '\n%s\nThis must be a throw-away VM. Type the host name (%s) to continue: ' "$1" "$(hostname)"
  local ans; read -r ans; [ "$ans" = "$(hostname)" ] || die "not confirmed"
}

cmd_check() {
  say "the VM"
  need_sudo
  . /etc/os-release
  note "OS: $PRETTY_NAME, kernel $(uname -r), $(nproc) CPUs, $(free -g | awk '/^Mem:/{print $2}') GB RAM"
  [ "${VERSION_ID:-}" = "22.04" ] || note "WARNING: Hallym runs Ubuntu 22.04; the rehearsal was done on it"
  local free; free=$(df -BG --output=avail / | tail -1 | tr -dc '0-9')
  note "free disk on /: ${free} GB (the simulation needs about 45 GB: a 40 GB loop file for /raid/workspace)"
  [ "${free:-0}" -ge 45 ] || note "WARNING: not enough free disk for the default SIM_RAID_SIZE=40G (set a smaller SIM_RAID_SIZE)"
  if systemctl is-active kubelet k3s rke2-server 2>/dev/null | grep -qx active || [ -e /etc/kubernetes/admin.conf ]; then
    die "this VM runs Kubernetes: the simulation refuses it, and Hallym has none"
  fi
  note "Kubernetes: none running"
  note "Docker: $(command -v docker >/dev/null && sudo docker ps -q 2>/dev/null | wc -l || echo 'not installed (setup installs it)') container(s) running"
  if command -v nvidia-smi >/dev/null 2>&1; then
    local real; real=$(sudo nvidia-smi --query-gpu=uuid --format=csv,noheader 2>/dev/null | grep -vc '^GPU-00000000-0000-0000-0000-' || true)
    note "real GPUs: $real"
    [ "$real" -le 3 ] || note "WARNING: setup supports at most three real GPUs. Use a VM with two or three for the GPU rehearsal."
    sudo nvidia-smi --query-gpu=index,name,uuid --format=csv,noheader 2>/dev/null | sed 's/^/      /'
    local busy; busy=$(sudo nvidia-smi --query-compute-apps=gpu_uuid --format=csv,noheader 2>/dev/null | tr -d " " | grep -v "^GPU-00000000-0000-0000-0000-" | sort -u | wc -l || true)
    [ "${busy:-0}" = 0 ] || note "WARNING: $busy real GPU(s) have compute processes; the platform's allow-list needs idle GPUs"
    [ "${real:-0}" -ge 2 ] || note "WARNING: fewer than two real GPUs: the GPU stages of the rehearsal (an allow-list plus a GPU left to the users) need two"
  else
    note "no nvidia-smi: the simulation uses stubs only (SIM_REAL_GPUS=0 behaviour); install the NVIDIA driver to rehearse the GPU stages"
  fi
  if [ -e "/var/lib/cnlab-sim/IS_SIMULATION" ]; then note "the simulation is already set up here (baseline: $(sudo ls -l --time-style=long-iso /var/lib/cnlab-sim/snap/epoch 2>/dev/null | awk '{print $6" "$7}'))"; fi
}

# The Hallym host has none of the node software a node image may carry, and its /usr/bin/runc belongs to Docker's containerd.io.
clean_node_software() {
  local pk="" p
  for p in cnlab-runtime kubelet kubeadm kubectl cri-tools kubernetes-cni cri-o; do dpkg -s "$p" >/dev/null 2>&1 && pk="$pk $p"; done
  if [ -z "$pk" ] && ! systemctl is-enabled kubelet crio >/dev/null 2>&1; then return 0; fi
  say "this VM carries pre-installed node software:$pk"
  confirm "It is purged (kubelet and crio disabled; their configuration, state, apt source and keyring removed) so the VM looks like Hallym."
  sudo systemctl disable --now kubelet crio >/dev/null 2>&1 || true
  for p in cnlab-runtime kubelet kubeadm kubectl cri-tools kubernetes-cni cri-o; do dpkg -s "$p" >/dev/null 2>&1 && sudo apt-mark unhold "$p" >/dev/null 2>&1 || true; done
  # shellcheck disable=SC2086
  sudo DEBIAN_FRONTEND=noninteractive apt-get purge -y $pk >/dev/null 2>&1 || true
  sudo rm -f /etc/apt/sources.list.d/kubernetes.list /etc/apt/keyrings/kubernetes-apt-keyring.gpg /etc/default/kubelet /etc/crictl.yaml \
    /var/lib/node-bootstrap-complete /usr/local/bin/oras /usr/local/bin/crictl /usr/local/bin/crio /usr/local/bin/crun /usr/local/bin/conmon /usr/local/bin/cnlab-runtime
  sudo rm -rf /etc/systemd/system/kubelet.service.d /etc/crio /etc/cnlab /var/lib/kubelet /var/lib/crio /var/lib/containers /etc/containers /etc/criu
  sudo systemctl daemon-reload; sudo apt-get update -qq >/dev/null 2>&1 || true
  note "after the clean-up: active units: $(systemctl is-active kubelet crio 2>/dev/null | grep -c '^active' || true); runc owner: $(dpkg -S /usr/bin/runc 2>&1 | head -1)"
}

cmd_setup() {
  need_sudo
  if systemctl is-active kubelet k3s rke2-server 2>/dev/null | grep -qx active || [ -e /etc/kubernetes/admin.conf ]; then
    die "this VM runs Kubernetes; refusing"
  fi
  if [ "$REAL_EIGHT" = 1 ]; then
    [ ! -e "${HALLYM_GPU_STATE:-"$HOME/.local/state/hallym-real-gpu"}" ] ||
      die "an eight-GPU rehearsal state already exists"
    sudo -n test ! -e /var/lib/cnlab-sim/backup/done ||
      die "this VM has already been configured for a rehearsal; use a fresh disposable VM"
    sim check-setup
    confirm "Eight-GPU setup will reconfigure Docker, ufw, sshd, user accounts, storage and NVIDIA runtime settings on $(hostname), then start five CUDA jobs."
    # The hostname was confirmed above. Avoid a second prompt during this mode's
    # cleanup of preinstalled node packages.
    YES=1
  else
    sim check-gpus
    confirm "setup RECONFIGURES $(hostname): ufw (reset to the Hallym rules), Docker (daemon.json, restart), sshd (extra port 20040), timezone, 11 user accounts, a loop-mounted /raid/workspace, fake NVIDIA services and 6 job containers. Everything is backed up first and \`restore\` undoes it as far as it can."
  fi
  clean_node_software
  say "running the simulation"
  if [ "$REAL_EIGHT" = 1 ]; then
    sim setup
    HALLYM_DOCKER_GPU_RUNTIME=nvidia-legacy "$HERE/hallym-real-gpu-host.sh" start --indices 0 1 2 3 4
    say "taking the eight-GPU preservation baseline"
    "$HERE/hallym-real-gpu-host.sh" snapshot
    note "Use allowed.txt for spec.safety.gpuAllowList. Join the worker and verify before enabling Volcano."
  else
    sim setup 2>&1 | tail -30
    say "taking the baseline"
    sim snapshot
    note "next: ./hallym-node.sh report   (what it imitates, the expected preflight and how to install on it)"
  fi
}

case "$CMD" in
  check) cmd_check;;
  setup) cmd_setup;;
  snapshot) need_sudo; sim snapshot;;
  verify)
    need_sudo
    if [ "$REAL_EIGHT" = 1 ]; then "$HERE/hallym-real-gpu-host.sh" verify; else sim verify; fi
    ;;
  report) need_sudo; sim report;;
  restore) need_sudo; confirm "restore undoes the simulation (ufw, Docker, sshd, users, hostname, fstab)."; sim restore;;
esac
