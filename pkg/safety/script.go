package safety

import (
	"fmt"
	"regexp"
	"strings"
)

// trackedDirs are directories in which every new regular file is recorded in
// the ledger after a phase. Only files the provisioner is expected to create
// live here; the delete script additionally limits removals to known paths.
const trackedDirs = "/etc/crio /etc/crio/crio.conf.d /etc/containers /etc/containers/registries.conf.d /etc/criu /etc/cni/net.d /opt/cni/bin " +
	"/etc/systemd/system/kubelet.service.d /etc/apt/sources.list.d /etc/apt/keyrings /etc/sysctl.d " +
	"/etc/modules-load.d /etc/default /usr/local/bin /usr/local/sbin /usr/local/libexec/crio"

// prelude defines the ledger helper every guarded step shares.
const prelude = `export LC_ALL=C
CNLAB_DIR=__LEDGER__
cnlab_ledger() { sudo install -d -m 0755 "$CNLAB_DIR"; printf '%s\n' "$*" | sudo tee -a "$CNLAB_DIR/ledger" >/dev/null; }
`

// aptGuardFunc installs packages only when the apt plan neither removes nor
// upgrades/downgrades anything already installed. No pipeline is used in the
// conditions: under pipefail a grep -q that exits early could make the writer
// fail with SIGPIPE and silently skip the check.
const aptGuardFunc = `cnlab_apt_install() {
  local plan n
  # shellcheck disable=SC2086
  plan=$(sudo env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 ${CNLAB_APT_OPTS:-} -s install --no-upgrade -y "$@" 2>&1) || {
    printf '%s\n' "$plan" >&2
    echo "SAFETY-APT: apt cannot resolve: $*" >&2
    return 86
  }
  if grep -Eq '^(Remv|Purg) ' <<<"$plan"; then
    echo "SAFETY-APT: refusing to install $*: it would remove packages:" >&2
    grep -E '^(Remv|Purg) ' <<<"$plan" >&2
    return 86
  fi
  if grep -Eq '^Inst [^ ]+ \[' <<<"$plan"; then
    echo "SAFETY-APT: refusing to install $*: it would upgrade or downgrade installed packages:" >&2
    grep -E '^Inst [^ ]+ \[' <<<"$plan" >&2
    return 86
  fi
  while IFS= read -r n; do cnlab_ledger "pkg $n"; done < <(awk '/^Inst /{print $2}' <<<"$plan")
  # shellcheck disable=SC2086
  sudo env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=5 ${CNLAB_APT_OPTS:-} install -y --no-upgrade "$@"
}
`

const enableUnitFunc = `cnlab_enable_unit() {
  local u="$1"; shift
  systemctl is-enabled --quiet "$u" 2>/dev/null || cnlab_ledger "unit $u"
  sudo systemctl enable "$@" "$u"
}
`

// AptGuardFunc is exported for the runtime package, whose install script is
// shared with the cloud-init providers and builds its own step text.
func AptGuardFunc() string {
	return strings.ReplaceAll(prelude, "__LEDGER__", LedgerDir) + aptGuardFunc
}

// WithGuards prepends the helper functions a step uses. Each provisioning step
// runs in its own SSH session, so every step carries its own definitions.
func WithGuards(step string) string {
	if !strings.Contains(step, "cnlab_") {
		return step
	}
	var b strings.Builder
	b.WriteString(strings.ReplaceAll(prelude, "__LEDGER__", LedgerDir))
	if strings.Contains(step, "cnlab_apt_install") {
		b.WriteString(aptGuardFunc)
	}
	if strings.Contains(step, "cnlab_enable_unit") {
		b.WriteString(enableUnitFunc)
	}
	b.WriteString(step)
	return b.String()
}

var aptInstallRE = regexp.MustCompile(`(?:sudo +)?(?:env +)?(?:DEBIAN_FRONTEND=noninteractive +)?apt-get(?: +-o +\S+)* +install(?: +-y)? +`)

// RewriteSteps turns steps of the standard flow into their PreserveExisting
// form: every apt install goes through the guarded installer without the flags
// that let apt change held packages, services are enabled through the ledger,
// timers that other people rely on are left running, and NFS exports are
// restricted to nfsClients (an exports(5) client list) instead of '*'.
func RewriteSteps(steps []string, nfsClients string) []string {
	r := strings.NewReplacer(
		" --allow-change-held-packages", "",
		" --allow-downgrades", "",
		"sudo systemctl stop unattended-upgrades apt-daily.service apt-daily-upgrade.service 2>/dev/null || true", "true",
		"sudo systemctl enable --now iscsid", "cnlab_enable_unit iscsid --now",
		"sudo systemctl enable --now nfs-kernel-server", "cnlab_enable_unit nfs-kernel-server --now",
		"sudo systemctl enable kubelet", "cnlab_enable_unit kubelet",
		" *(rw,sync,no_subtree_check,no_root_squash)", " "+nfsClients,
	)
	out := make([]string, len(steps))
	for i, s := range steps {
		s = r.Replace(s)
		s = aptInstallRE.ReplaceAllString(s, "cnlab_apt_install ")
		out[i] = WithGuards(s)
	}
	return out
}

// snapshotFuncs prints the protected state: one line per existing unit and
// file. Files that do not exist are not listed, so a file the provisioner
// legitimately creates (a new runc, say) is not drift, while an overwrite or
// removal of an existing one is.
func snapshotFuncs(p Params) string {
	r := strings.NewReplacer(
		"__UNITS__", strings.Join(p.Services, " "),
		"__FILES__", strings.Join(p.Files, " "),
		"__TRACKED__", trackedDirs,
	)
	return r.Replace(`cnlab_snapshot() {
  local u g f
  for u in __UNITS__; do
    if systemctl cat "$u" >/dev/null 2>&1; then
      printf 'UNIT %s active=%s pid=%s since=%s\n' "$u" \
        "$(systemctl is-active "$u" 2>/dev/null)" \
        "$(systemctl show -p MainPID --value "$u" 2>/dev/null)" \
        "$(systemctl show -p ActiveEnterTimestampMonotonic --value "$u" 2>/dev/null)"
    fi
  done
  for g in __FILES__; do
    for f in $g; do
      if [ -f "$f" ]; then printf 'FILE %s %s\n' "$f" "$(sudo sha256sum "$f" | cut -d' ' -f1)"; fi
    done
  done
  printf 'BOOT %s\n' "$(cat /proc/sys/kernel/random/boot_id)"
}
cnlab_tracked_list() {
  local d
  for d in __TRACKED__; do
    if [ -d "$d" ]; then sudo find "$d" -maxdepth 1 -type f 2>/dev/null; fi
  done
  if [ -f /etc/crictl.yaml ]; then echo /etc/crictl.yaml; fi
}
`)
}

// GuardInitStep captures the baseline once. It is the first step of a
// PreserveExisting run and a no-op when a baseline already exists.
func GuardInitStep(p Params) string {
	s := strings.ReplaceAll(prelude, "__LEDGER__", LedgerDir) + snapshotFuncs(p) + `sudo install -d -m 0755 "$CNLAB_DIR"
if [ ! -s "$CNLAB_DIR/baseline.snap" ]; then
  cnlab_snapshot | sudo tee "$CNLAB_DIR/baseline.snap.tmp" >/dev/null
  sudo mv "$CNLAB_DIR/baseline.snap.tmp" "$CNLAB_DIR/baseline.snap"
  dpkg-query -W -f='${Package}\n' | sort | sudo tee "$CNLAB_DIR/baseline.packages" >/dev/null
  cnlab_tracked_list | sort -u | sudo tee "$CNLAB_DIR/tracked.base" >/dev/null
  if [ -f /etc/exports ]; then sudo cp -p /etc/exports "$CNLAB_DIR/exports.base"; else : | sudo tee "$CNLAB_DIR/exports.base" >/dev/null; fi
  if [ -f /etc/fstab ]; then sudo cp -p /etc/fstab "$CNLAB_DIR/fstab.base"; else : | sudo tee "$CNLAB_DIR/fstab.base" >/dev/null; fi
  { sudo docker ps --no-trunc --format '{{.ID}} {{.Names}} {{.RunningFor}}' 2>/dev/null || true; } | sudo tee "$CNLAB_DIR/baseline.containers" >/dev/null
  echo "SAFETY: baseline of the protected host state captured in $CNLAB_DIR"
else
  echo "SAFETY: baseline already present in $CNLAB_DIR"
fi
`
	return s
}

// GuardCheckStep proves that the protected state still equals the baseline and
// records the files created in the tracked directories. It exits 87 with the
// DriftMarker when something changed.
func GuardCheckStep(p Params, phase string) string {
	phase = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == ' ' || r == '-' || r == '.' {
			return r
		}
		return '_'
	}, phase)
	s := strings.ReplaceAll(prelude, "__LEDGER__", LedgerDir) + snapshotFuncs(p) + `cur=$(mktemp)
trap 'rm -f "$cur"' EXIT
if [ ! -s "$CNLAB_DIR/baseline.snap" ]; then
  echo "__DRIFT__: no baseline in $CNLAB_DIR (was the ledger directory removed?)" >&2
  exit 87
fi
cnlab_snapshot > "$cur"
bad=$(grep -Fxvf "$cur" "$CNLAB_DIR/baseline.snap" || true)
if [ -n "$bad" ]; then
  echo "__DRIFT__: protected host state changed during phase '__PHASE__':" >&2
  printf '%s\n' "$bad" >&2
  echo "__DRIFT__: if the node was rebooted on purpose, remove $CNLAB_DIR/baseline.snap and retry" >&2
  exit 87
fi
new=$(cnlab_tracked_list | sort -u | sudo comm -13 "$CNLAB_DIR/tracked.base" - || true)
if [ -n "$new" ]; then
  while IFS= read -r f; do cnlab_ledger "file $f"; done <<<"$new"
  cnlab_tracked_list | sort -u | sudo tee "$CNLAB_DIR/tracked.base" >/dev/null
fi
echo "SAFETY: protected host state unchanged after '__PHASE__'"
`
	return strings.NewReplacer("__DRIFT__", DriftMarker, "__PHASE__", phase).Replace(s)
}

// CleanupSteps replaces the Cleanup phase. The standard phase stops unattended
// upgrades, resets kubeadm, deletes CNI state and removes packages; none of it
// is needed (or allowed) on a host the preflight proved has no Kubernetes.
func CleanupSteps(p Params) []string {
	return []string{
		GuardInitStep(p),
		`echo "SAFETY: cleanup skipped (PreserveExisting): nothing is stopped, reset, removed or disabled"`,
	}
}

// SystemSettingsSteps replaces the System Settings phase: no swapoff and no
// fstab edit (kubelet runs with failSwapOn=false), kernel modules and sysctls
// are only added, inotify limits are only raised, and sysctl --system (which
// re-applies every file on the host) is never run.
func SystemSettingsSteps(p Params) []string {
	steps := []string{
		// Cilium's agent sets net.ipv4.conf.all.rp_filter to 0 (and writes a drop-in that keeps it there): the value the host has
		// now is recorded so the teardown can put it back.
		WithGuards(`if ! grep -q '^sysctl-baseline net.ipv4.conf.all.rp_filter=' "$CNLAB_DIR/ledger" 2>/dev/null; then
  cnlab_ledger "sysctl-baseline net.ipv4.conf.all.rp_filter=$(sysctl -n net.ipv4.conf.all.rp_filter 2>/dev/null || echo 0)"
fi`),
		WithGuards(`for m in overlay br_netfilter; do
  lsmod | grep -q "^$m " || cnlab_ledger "module $m"
  sudo modprobe "$m"
done
if [ ! -e /etc/modules-load.d/k8s.conf ]; then
  printf 'overlay\nbr_netfilter\n' | sudo tee /etc/modules-load.d/k8s.conf >/dev/null
fi`),
		WithGuards(`if [ ! -e /etc/sysctl.d/k8s.conf ]; then
  printf 'net.bridge.bridge-nf-call-iptables=1\nnet.bridge.bridge-nf-call-ip6tables=1\nnet.ipv4.ip_forward=1\n' | sudo tee /etc/sysctl.d/k8s.conf >/dev/null
fi
sudo sysctl -w net.bridge.bridge-nf-call-iptables=1 net.bridge.bridge-nf-call-ip6tables=1 net.ipv4.ip_forward=1
raise() {
  local cur
  cur=$(sysctl -n "$1" 2>/dev/null || echo 0)
  if [ "$cur" -lt "$2" ]; then
    sudo sysctl -w "$1=$2"
    printf '%s=%s\n' "$1" "$2" | sudo tee -a /etc/sysctl.d/99-cnlab-inotify.conf >/dev/null
  else
    echo "$1 is already $cur (>= $2): left as it is"
  fi
}
raise fs.inotify.max_user_instances 8192
raise fs.inotify.max_user_watches 1048576`),
	}
	return append(steps, FirewallSteps(p)...)
}

// FirewallSteps adds the ufw rules a default-deny host needs, only when
// spec.safety.firewall.manage is set and ufw is active. Rules are only added,
// each tagged with a comment so the delete script removes exactly those. The
// pod range is not allowed to be routed TO: that would expose every NodePort.
func FirewallSteps(p Params) []string {
	if !p.ManageFirewall {
		return nil
	}
	var b strings.Builder
	b.WriteString(`if [ "$(sudo -n ufw status 2>/dev/null | awk 'NR==1{print $2}')" = active ]; then` + "\n")
	for _, r := range RequiredFirewallRules(p) {
		fmt.Fprintf(&b, "  sudo ufw %s comment 'cnlab-provisioner' >/dev/null\n", r)
	}
	b.WriteString("  echo 'SAFETY: ufw rules added (tagged cnlab-provisioner)'\nelse\n  echo 'SAFETY: ufw is not active; no firewall rule added'\nfi\n")
	return []string{b.String()}
}

// TimeSyncCheckStep replaces the chrony/timezone step: the host clock is never
// reconfigured, only checked.
func TimeSyncCheckStep() string {
	return `if [ "$(timedatectl show -p NTPSynchronized --value 2>/dev/null)" = yes ]; then
  echo "SAFETY: host clock is already synchronized; time synchronization left untouched"
else
  echo "WARNING: host clock is not NTP-synchronized; PreserveExisting does not change time synchronization" >&2
fi`
}

// NVIDIARuntimeHandlerSteps replaces the steps that register the nvidia-legacy
// CRI-O handler. They never create or modify anything under
// /usr/local/nvidia/toolkit when that directory already exists, because
// Docker's NVIDIA runtimes point at it; a placeholder is written only on a
// host that has no toolkit directory at all.
func NVIDIARuntimeHandlerSteps() []string {
	const bin = "/usr/local/nvidia/toolkit/nvidia-container-runtime.legacy"
	return []string{
		`sudo mkdir -p /etc/crio/crio.conf.d`,
		`if [ ! -e ` + bin + ` ]; then
  if [ -e /usr/local/nvidia/toolkit ]; then
    echo "SAFETY-REFUSED: /usr/local/nvidia/toolkit exists but has no nvidia-container-runtime.legacy; refusing to create files there (Docker's runtimes use that directory)" >&2
    exit 1
  fi
  sudo mkdir -p /usr/local/nvidia/toolkit
  printf '#!/bin/sh\necho "nvidia toolkit not installed yet" >&2\nexit 1\n' | sudo tee ` + bin + ` >/dev/null
  sudo chmod 0755 ` + bin + `
fi`,
		`printf '[crio.runtime]\n  [crio.runtime.runtimes]\n    [crio.runtime.runtimes.nvidia-legacy]\n      runtime_path = "` + bin + `"\n      runtime_type = "oci"\n' \
  | sudo tee /etc/crio/crio.conf.d/9998-nvidia-legacy.conf > /dev/null`,
	}
}
