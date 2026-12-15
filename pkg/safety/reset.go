package safety

import "strings"

// resetScript is the PreserveExisting node teardown. The standard one purges
// the NVIDIA container toolkit, deletes /etc/cdi, /etc/containers and
// /var/lib/containers, removes runc and criu binaries and runs apt autoremove,
// which on a shared host removes things the provisioner never installed. This
// one removes only what the ledger says the provisioner added, and removes a
// package only when the purge removes nothing else.
const resetScript = `export LC_ALL=C
CNLAB_DIR=__LEDGER__
L="$CNLAB_DIR/ledger"
if [ ! -d "$CNLAB_DIR" ]; then
  echo "SAFETY: no ledger on this host: nothing the provisioner added is removed"
  exit 0
fi
sudo touch "$L"
in_ledger() { grep -qxF -- "$1" "$L"; }

# Kubernetes state: the preflight proved there was none before this run.
if command -v kubeadm >/dev/null 2>&1; then
  sudo kubeadm reset --force --cri-socket=unix:///var/run/crio/crio.sock >/dev/null 2>&1 || true
fi
sudo systemctl stop kubelet crio 2>/dev/null || true
while read -r _ u; do
  if [ -n "$u" ]; then sudo systemctl disable --now "$u" 2>/dev/null || true; fi
done < <(grep '^unit ' "$L" | sort -u)
sudo rm -rf /etc/kubernetes /var/lib/kubelet /var/lib/etcd /run/crio /var/run/crio /var/lib/crio
for l in flannel.1 cni0 kube-ipvs0 cilium_host cilium_net cilium_vxlan; do
  sudo ip link delete "$l" 2>/dev/null || true
done
__NETWORK_CLEANUP__
# Firewall: exactly the rules tagged by the provisioner.
for i in $(seq 1 50); do
  n=$(sudo ufw status numbered 2>/dev/null | grep -F 'cnlab-provisioner' | head -1 | sed -E 's/^\[ *([0-9]+)\].*/\1/')
  if [ -z "$n" ]; then break; fi
  sudo ufw --force delete "$n" >/dev/null
done

# NFS exports the provisioner appended (other lines are kept).
if grep -q '^export ' "$L"; then
  grep '^export ' "$L" | sed 's/^export //' | sort -u > "$CNLAB_DIR/our-exports"
  sudo sh -c "grep -vxFf '$CNLAB_DIR/our-exports' /etc/exports > /etc/exports.cnlab.tmp; cat /etc/exports.cnlab.tmp > /etc/exports; rm -f /etc/exports.cnlab.tmp"
  sudo exportfs -ra 2>/dev/null || true
fi
if in_ledger "fstab /shared-pvc/checkpoint-storage"; then
  sudo umount /shared-pvc/checkpoint-storage 2>/dev/null || true
  sudo sed -i '\|[[:space:]]/shared-pvc/checkpoint-storage[[:space:]]|d' /etc/fstab
fi

# Nginx HTTPS edge proxy: only the config file and self-signed pair the provisioner wrote.
# The host's own Nginx sites and certificates are left alone; Nginx is reloaded, never
# restarted, and only when the remaining config is valid. (If the provisioner installed
# Nginx, the package purge below removes it.)
NGX_CONF=/etc/nginx/conf.d/remote-cluster-provisioner.conf
NGX_CERT_MARKER=/etc/nginx/tls/.remote-cluster-provisioner-selfsigned
if [ -f "$NGX_CONF" ] && sudo grep -Fxq '# Managed by remote-cluster-provisioner.' "$NGX_CONF"; then
  sudo rm -f "$NGX_CONF"
  if [ -f "$NGX_CERT_MARKER" ]; then
    fp=$(sudo openssl x509 -in /etc/nginx/tls/platform.crt -noout -fingerprint -sha256 2>/dev/null || true)
    if [ -n "$fp" ] && [ "${fp#*=}" = "$(sudo cat "$NGX_CERT_MARKER")" ]; then
      sudo rm -f /etc/nginx/tls/platform.crt /etc/nginx/tls/platform.key
    fi
    sudo rm -f "$NGX_CERT_MARKER"
  fi
  if in_ledger "nginx-tls-dir"; then sudo rmdir /etc/nginx/tls 2>/dev/null || true; fi
  if systemctl is-active --quiet nginx; then
    if sudo nginx -t >/dev/null 2>&1; then
      sudo systemctl reload nginx || true
    else
      echo "SAFETY: the host's Nginx config is invalid after removing $NGX_CONF; Nginx was not reloaded" >&2
    fi
  fi
fi

# Files: only paths the provisioner may have created, and only if ledgered.
grep '^file ' "$L" | sed 's/^file //' | sort -u | while IFS= read -r f; do
  case "$f" in
    /etc/crio/*|/etc/containers/*|/etc/criu/*|/etc/cni/net.d/*|/opt/cni/bin/*|/usr/local/libexec/crio/*|/etc/crictl.yaml|\
    /etc/systemd/system/kubelet.service.d/*|/etc/default/kubelet|/etc/modules-load.d/k8s.conf|\
    /etc/sysctl.d/k8s.conf|/etc/sysctl.d/99-cnlab-inotify.conf|\
    /etc/apt/sources.list.d/kubernetes.list|/etc/apt/sources.list.d/cri-o.list|\
    /etc/apt/keyrings/kubernetes-apt-keyring.gpg|/etc/apt/keyrings/cri-o-apt-keyring.gpg|\
    /usr/local/bin/kubeconfig-refresh.sh|/etc/systemd/system/kubeconfig-refresh.service|/etc/systemd/system/kubeconfig-refresh.timer|\
    /usr/local/bin/oras|/usr/local/bin/cilium|/usr/local/bin/crictl|/usr/local/bin/crun|/usr/local/bin/conmon|/usr/local/bin/crio|\
    /usr/local/sbin/runc|/usr/local/sbin/criu)
      sudo rm -f -- "$f" ;;
    *)
      echo "SAFETY: leaving $f (not a file the provisioner may remove)" ;;
  esac
done
sudo systemctl daemon-reload 2>/dev/null || true

__ADDON_CLONES__
# Packages: purge the ones the provisioner installed, unless that would remove anything else.
pkgs=$(grep '^pkg ' "$L" | awk '{print $2}' | sort -u | while read -r p; do dpkg -s "$p" >/dev/null 2>&1 && echo "$p"; done)
if [ -n "$pkgs" ]; then
  # The provisioner holds kubelet, kubeadm and kubectl after installing them, and apt aborts the WHOLE purge when
  # a held package is in it. Only packages of this ledger are unheld, so a hold of the host's own is never lifted.
  sudo apt-mark unhold $pkgs >/dev/null 2>&1 || true
  plan=$(sudo apt-get -s purge $pkgs 2>&1)
  extra=$(grep -E '^(Purg|Remv) ' <<<"$plan" | awk '{print $2}' | sort -u | grep -vxFf <(printf '%s\n' $pkgs | sort -u) || true)
  if [ -n "$extra" ]; then
    echo "SAFETY: not purging the provisioner's packages: that would also remove: $extra" >&2
  else
    if ! sudo env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 purge -y $pkgs; then
      echo "SAFETY: purging the provisioner's packages failed; still installed: $(echo $pkgs)" >&2
    fi
  fi
fi

# CRI-O/CRIU files of other packages that the runtime diverted: give them back now that the runtime is gone.
if [ -s "$CNLAB_DIR/diverts" ] && ! dpkg -s cnlab-runtime >/dev/null 2>&1; then
  sort -u "$CNLAB_DIR/diverts" | while IFS= read -r d; do
    sudo dpkg-divert --package cnlab-runtime --rename --remove "$d" || echo "SAFETY: could not undo the diversion of $d" >&2
  done
fi

# The backup of what the runtime replaced is kept: it is the way back.
sudo find "$CNLAB_DIR" -mindepth 1 -maxdepth 1 ! -name backup -exec rm -rf {} + 2>/dev/null || true
if [ -d "$CNLAB_DIR/backup" ] && [ -n "$(find "$CNLAB_DIR/backup" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | head -1)" ]; then
  echo "SAFETY: the backup of the host's original runtime files is kept in $CNLAB_DIR/backup"
else
  sudo rm -rf "$CNLAB_DIR"
fi
echo "node reset complete (PreserveExisting: only what the provisioner added was removed)"
`

// networkLeftoverCleanup removes what Cilium and kube-proxy leave on the host: kubeadm reset removes none of it. After the
// teardown of run 17 of the rehearsal the host still had 91 IPv4 and 41 IPv6 iptables lines (the jumps in INPUT, FORWARD,
// OUTPUT, PREROUTING and POSTROUTING and the KUBE-* / CILIUM_* chains), Cilium's ip rule, pinned BPF objects, a cgroup mount
// and /etc/sysctl.d/99-zzz-override_cilium.conf, which Cilium's agent writes and which keeps net.ipv4.conf.all.rp_filter at
// 0 (reverse-path filtering off host-wide) across reboots. Everything is matched by the names of the two components; the
// owners' rules (Docker's chains, ufw's) are never touched and no table is ever flushed. The preflight proved the host had
// no Kubernetes before this run, so these names are ours. Kernel modules (ip_vs, br_netfilter, ...) and the IPVS table are
// left alone: unloading a module can delete the host's bridges (the simulation did exactly that), and the IPVS virtual
// services are inert once kube-ipvs0 is gone.
const networkLeftoverCleanup = `for ipt in iptables ip6tables; do
  command -v "$ipt" >/dev/null 2>&1 || continue
  for t in filter nat mangle raw; do
    for ch in $(sudo "$ipt" -t "$t" -S 2>/dev/null | awk '($1=="-P" || $1=="-N") && $2 !~ /^(KUBE-|CILIUM_)/ {print $2}'); do
      for n in $(sudo "$ipt" -t "$t" -L "$ch" --line-numbers -n 2>/dev/null | awk '$2 ~ /^(KUBE-|CILIUM_)/ {print $1}' | sort -rn); do
        sudo "$ipt" -t "$t" -D "$ch" "$n" 2>/dev/null || true
      done
    done
    chains=$(sudo "$ipt" -t "$t" -S 2>/dev/null | awk '$1=="-N" && ($2 ~ /^KUBE-/ || $2 ~ /^CILIUM_/) {print $2}')
    for c in $chains; do sudo "$ipt" -t "$t" -F "$c" 2>/dev/null || true; done
    for c in $chains; do sudo "$ipt" -t "$t" -X "$c" 2>/dev/null || true; done
  done
done
for fam in -4 -6; do
  sudo ip $fam rule show 2>/dev/null | awk -F: '/lookup (2004|2005)([[:space:]]|$)/ {print $1}' | while read -r pr; do
    sudo ip $fam rule del priority "$pr" 2>/dev/null || true
  done
done
if mountpoint -q /run/cilium/cgroupv2 2>/dev/null; then sudo umount /run/cilium/cgroupv2 2>/dev/null || true; fi
if mountpoint -q /run/cilium/cgroupv2 2>/dev/null; then
  echo "SAFETY: /run/cilium/cgroupv2 is still mounted: leaving /run/cilium" >&2
else
  sudo rm -rf /run/cilium 2>/dev/null || true
fi
sudo rm -rf /sys/fs/bpf/cilium 2>/dev/null || true
sudo find /sys/fs/bpf/tc -name 'cilium_*' -delete 2>/dev/null || true
sudo find /sys/fs/bpf/tc -depth -type d -empty -delete 2>/dev/null || true
sudo rm -f /etc/sysctl.d/99-zzz-override_cilium.conf
base=$(grep -m1 '^sysctl-baseline net.ipv4.conf.all.rp_filter=' "$L" 2>/dev/null | sed 's/.*=//')
if [ -n "$base" ] && [ "$(sysctl -n net.ipv4.conf.all.rp_filter 2>/dev/null)" != "$base" ]; then
  sudo sysctl -w "net.ipv4.conf.all.rp_filter=$base" >/dev/null 2>&1 || true
fi
`

// addonClonesCleanup removes the git clones the Addons phase makes in /tmp (/tmp/catalog, /tmp/remote-cluster-provisioner; about
// 25 MB, left behind after the teardown of the rehearsal). A directory is removed only when it is a clone of the project's own
// repositories, so a directory of the same name that belongs to the host's owners is never touched.
const addonClonesCleanup = `if command -v git >/dev/null 2>&1; then
  for d in /tmp/catalog /tmp/remote-cluster-provisioner; do
    if [ -d "$d/.git" ] && git -C "$d" remote get-url origin 2>/dev/null | grep -q 'github.com/vitu-mafeni/'; then
      sudo rm -rf -- "$d"
    fi
  done
fi
`

// AddonClonesCleanupStep is the clean-up of the Addons phase's git clones in /tmp.
func AddonClonesCleanupStep() string { return addonClonesCleanup }

// NetworkLeftoverCleanupStep is the clean-up of Cilium's and kube-proxy's host leftovers; it expects L to be the ledger file.
func NetworkLeftoverCleanupStep() string { return networkLeftoverCleanup }

// KubeconfigRefreshLedgerStep records the kubeconfig-refresh script and its systemd units, which the controller deploys after the
// control plane is Ready, in the node's ledger, so the teardown disables the timer and removes the files. Without it the timer
// stayed enabled on the host after the teardown.
func KubeconfigRefreshLedgerStep() string {
	return `sudo install -d -m 0755 ` + LedgerDir + `
printf 'file /usr/local/bin/kubeconfig-refresh.sh\nfile /etc/systemd/system/kubeconfig-refresh.service\nfile /etc/systemd/system/kubeconfig-refresh.timer\nunit kubeconfig-refresh.timer\n' | sudo tee -a ` + LedgerDir + `/ledger >/dev/null
`
}

// ResetScript returns the PreserveExisting teardown script.
func ResetScript() string {
	s := strings.ReplaceAll(resetScript, "__NETWORK_CLEANUP__", networkLeftoverCleanup)
	s = strings.ReplaceAll(s, "__ADDON_CLONES__", addonClonesCleanup)
	return strings.ReplaceAll(s, "__LEDGER__", LedgerDir)
}
