package safety

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
)

// Severity of a preflight finding.
type Severity string

const (
	// SeverityBlock stops provisioning before anything is changed.
	SeverityBlock Severity = "block"
	// SeverityWarn is logged and surfaced; provisioning continues.
	SeverityWarn Severity = "warn"
	// SeverityInfo is informational.
	SeverityInfo Severity = "info"
)

// Finding is one result of the preflight evaluation.
type Finding struct {
	Code     string
	Severity Severity
	Message  string
}

func (f Finding) String() string { return fmt.Sprintf("[%s] %s", f.Code, f.Message) }

// ackable are the blocking findings a human may accept through
// spec.safety.acknowledgedFindings. Every other block can never be overridden:
// proceeding would disturb the host or cannot work.
var ackable = map[string]bool{
	"disk-low":              true,
	"gpu-allowlist-busy":    true,
	"existing-config-files": true,
	"kubectl-shadowed":      true,
}

// preflightScript only reads. Every line it prints is KEY=VALUE.
const preflightScript = `export LC_ALL=C
unit_state() { systemctl is-active "$1" 2>/dev/null || true; }
echo "HOSTNAME=$(hostname 2>/dev/null)"
for x in kubelet crio k3s k3s-agent rke2-server rke2-agent snap.microk8s.daemon-kubelite; do
  echo "UNIT_$x=$(unit_state $x)"
done
echo "ADMIN_CONF=$([ -e /etc/kubernetes/admin.conf ] && echo yes || echo no)"
echo "KUBELET_CONF=$([ -e /etc/kubernetes/kubelet.conf ] && echo yes || echo no)"
echo "K3S_STATE=$([ -d /var/lib/rancher/k3s ] && echo yes || echo no)"
echo "CRIO_STATE=$([ -n "$(ls -A /var/lib/crio 2>/dev/null)" ] && echo yes || echo no)"
echo "CONTAINERS_STORAGE=$([ -n "$(ls -A /var/lib/containers/storage 2>/dev/null)" ] && echo yes || echo no)"
echo "LEDGER=$([ -d __LEDGER__ ] && echo yes || echo no)"
echo "RUNC_PRESENT=$([ -e /usr/bin/runc ] && echo yes || echo no)"
echo "RUNC_OWNER=$(dpkg -S /usr/bin/runc 2>/dev/null | head -1 | cut -d: -f1)"
echo "KUBECTL_K3S=$(p=$(command -v kubectl 2>/dev/null); if [ -n "$p" ] && { readlink -f "$p" | grep -q k3s || "$p" version --client 2>&1 | grep -q '+k3s'; }; then echo yes; else echo no; fi)"
echo "EXISTING_PATHS=$(for f in /etc/apt/sources.list.d/kubernetes.list /etc/apt/sources.list.d/cri-o.list /etc/apt/keyrings/kubernetes-apt-keyring.gpg /etc/apt/keyrings/cri-o-apt-keyring.gpg /etc/default/kubelet /etc/systemd/system/kubelet.service.d/10-crio.conf; do [ -e "$f" ] && printf '%s,' "$f"; done; true)"
echo "PORTS=$(ss -Hltn 2>/dev/null | awk '{n=split($4,a,":"); print a[n]}' | sort -un | tr '\n' ',')"
echo "CIDRS=$( { ip -4 -o route show 2>/dev/null | awk '{print $1}'; ip -4 -o addr show 2>/dev/null | awk '{print $4}'; } | grep / | sort -u | tr '\n' ',')"
echo "UFW=$(sudo -n ufw status 2>/dev/null | awk 'NR==1{print $2}')"
echo "SWAP=$(swapon --noheadings 2>/dev/null | wc -l)"
echo "DISK_USED_PCT=$(df -P /var/lib 2>/dev/null | awk 'NR==2{gsub("%","",$5); print $5}')"
echo "NTP_SYNC=$(timedatectl show -p NTPSynchronized --value 2>/dev/null)"
echo "DOCKER_RUNNING=$(sudo -n docker ps -q 2>/dev/null | wc -l)"
if command -v nvidia-smi >/dev/null 2>&1; then
  echo "GPU_UUIDS=$(nvidia-smi --query-gpu=uuid --format=csv,noheader 2>/dev/null | tr -d ' ' | tr '\n' ',')"
  echo "GPU_BUSY=$(nvidia-smi --query-compute-apps=gpu_uuid,pid --format=csv,noheader 2>/dev/null | tr -d ' ' | tr '\n' ';')"
else
  echo "GPU_UUIDS="
  echo "GPU_BUSY="
fi
`

// PreflightScript returns the read-only script that collects the host facts
// Evaluate needs.
func PreflightScript() string {
	return strings.ReplaceAll(preflightScript, "__LEDGER__", LedgerDir)
}

// Facts are the KEY=VALUE pairs printed by PreflightScript.
type Facts map[string]string

// ParseFacts parses the preflight output; lines that are not KEY=VALUE are
// ignored.
func ParseFacts(out string) Facts {
	f := Facts{}
	for _, line := range strings.Split(out, "\n") {
		k, v, ok := strings.Cut(strings.TrimRight(line, "\r"), "=")
		if !ok || strings.TrimSpace(k) == "" {
			continue
		}
		f[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return f
}

func splitList(s, sep string) []string {
	var out []string
	for _, v := range strings.Split(s, sep) {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func overlaps(a, b *net.IPNet) bool { return a.Contains(b.IP) || b.Contains(a.IP) }

// requiredPorts are the host ports kubeadm, kubelet, etcd and kube-proxy bind.
func requiredPorts(nodeType string) []int {
	if nodeType == "control-plane" {
		return []int{2379, 2380, 6443, 10250, 10256, 10257, 10259}
	}
	return []int{10250, 10256}
}

// RequiredFirewallRules lists the ufw rules a node with an active ufw needs,
// as the arguments of `ufw`.
func RequiredFirewallRules(p Params) []string {
	rules := make([]string, 0, len(p.PodToHostPorts)+1+len(p.APIServerCIDRs))
	for _, port := range p.PodToHostPorts {
		rules = append(rules, fmt.Sprintf("allow from %s to any port %d proto tcp", p.PodSubnet, port))
	}
	rules = append(rules, fmt.Sprintf("route allow from %s", p.PodSubnet))
	for _, c := range p.APIServerCIDRs {
		rules = append(rules, fmt.Sprintf("allow from %s to any port 6443 proto tcp", c))
	}
	return rules
}

// Evaluate turns the host facts into findings.
func Evaluate(f Facts, p Params) []Finding {
	var out []Finding
	add := func(code string, sev Severity, format string, args ...any) {
		out = append(out, Finding{Code: code, Severity: sev, Message: fmt.Sprintf(format, args...)})
	}

	if !p.DisableVPN {
		add("vpn-not-supported", SeverityBlock,
			"PreserveExisting needs spec.disableVPN=true: the VPN setup installs WireGuard and changes routing, which the drift guard does not cover")
	}

	// An existing Kubernetes (or k3s/RKE2/MicroK8s) is never reset or adopted.
	var running []string
	var unitKeys []string
	for k := range f {
		if strings.HasPrefix(k, "UNIT_") {
			unitKeys = append(unitKeys, k)
		}
	}
	sort.Strings(unitKeys)
	for _, k := range unitKeys {
		if f[k] == "active" {
			running = append(running, strings.TrimPrefix(k, "UNIT_")+" is running")
		}
	}
	if f["ADMIN_CONF"] == "yes" {
		running = append(running, "/etc/kubernetes/admin.conf exists")
	}
	if f["KUBELET_CONF"] == "yes" {
		running = append(running, "/etc/kubernetes/kubelet.conf exists")
	}
	if len(running) > 0 {
		hint := ""
		if f["LEDGER"] == "yes" {
			hint = " (a previous run of the provisioner left a ledger; delete the RemoteCluster to remove what it added)"
		}
		add("existing-kubernetes", SeverityBlock,
			"the host already runs Kubernetes: %s; PreserveExisting never resets or adopts it%s", strings.Join(running, ", "), hint)
	}
	if f["K3S_STATE"] == "yes" && len(running) == 0 {
		add("k3s-remnants", SeverityInfo, "/var/lib/rancher/k3s exists but no Kubernetes is running; it is left untouched")
	}

	// Ports kubeadm needs.
	used := map[int]bool{}
	for _, s := range splitList(f["PORTS"], ",") {
		if n, err := strconv.Atoi(s); err == nil {
			used[n] = true
		}
	}
	var clash []string
	for _, port := range requiredPorts(p.NodeType) {
		if used[port] {
			clash = append(clash, strconv.Itoa(port))
		}
	}
	if len(clash) > 0 && len(running) == 0 {
		add("ports-in-use", SeverityBlock, "TCP ports needed by Kubernetes are already in use on the host: %s", strings.Join(clash, ", "))
	}

	// Pod/service ranges against the host's routes and addresses.
	_, podNet, _ := net.ParseCIDR(p.PodSubnet)
	_, svcNet, _ := net.ParseCIDR(p.ServiceSubnet)
	var podHits, svcHits []string
	for _, c := range splitList(f["CIDRS"], ",") {
		_, n, err := net.ParseCIDR(c)
		if err != nil {
			continue
		}
		if podNet != nil && overlaps(n, podNet) {
			podHits = append(podHits, c)
		}
		if svcNet != nil && overlaps(n, svcNet) {
			svcHits = append(svcHits, c)
		}
	}
	for _, hit := range []struct {
		what, cidr string
		nets       []string
	}{{"pod", p.PodSubnet, podHits}, {"service", p.ServiceSubnet, svcHits}} {
		if len(hit.nets) > 0 {
			add("cidr-overlap", SeverityBlock, "%d host route(s)/address(es) overlap the %s range %s: %s", len(hit.nets), hit.what, hit.cidr, listSome(hit.nets, 4))
		}
	}

	// k3s leaves an embedded kubectl in /usr/local/bin that shadows the kubectl package and
	// defaults to /etc/rancher/k3s/k3s.yaml instead of ~/.kube/config, which every kubectl
	// step of the provisioner relies on.
	if f["KUBECTL_K3S"] == "yes" && f["LEDGER"] != "yes" {
		add("kubectl-shadowed", SeverityBlock,
			"the kubectl on PATH is k3s's embedded kubectl (a k3s leftover): it defaults to /etc/rancher/k3s/k3s.yaml and ignores ~/.kube/config, so the provisioner's kubectl steps would fail or reach the wrong cluster; remove or rename that kubectl (and set no global KUBECONFIG), or acknowledge kubectl-shadowed once KUBECONFIG is handled")
	}

	// The runtime's runc is always installed privately, at /opt/cnlab/bin/runc, so it can never clash with
	// Docker's containerd.io (now or when Docker is installed or upgraded later). CRI-O is pointed there.
	{
		host := "the host has no /usr/bin/runc"
		if f["RUNC_PRESENT"] == "yes" {
			owner := f["RUNC_OWNER"]
			if owner == "" {
				owner = "no package"
			}
			host = fmt.Sprintf("the host's /usr/bin/runc (owned by %s) is left untouched", owner)
		}
		add("runtime-runc-relocated", SeverityInfo,
			"the runtime's own runc is installed at /opt/cnlab/bin/runc and CRI-O uses it; %s. CRI-O and CRIU are the runtime's own: existing CRI-O/containers/CNI/CRIU configuration and runtimes are backed up first under /var/lib/cnlab-provisioner/backup", host)
	}

	// Files the standard steps write unconditionally (the apt repository
	// definitions and keyrings, the kubelet defaults): the host already defines them.
	if paths := splitList(f["EXISTING_PATHS"], ","); len(paths) > 0 && f["LEDGER"] != "yes" {
		add("existing-config-files", SeverityBlock,
			"the host already has files the provisioner would overwrite: %s; acknowledge existing-config-files only if replacing them is acceptable", strings.Join(paths, ", "))
	}

	// kubeadm refuses non-RFC1123 (for example upper-case) node names.
	if h := f["HOSTNAME"]; h != "" && !nameRE.MatchString(h) {
		add("hostname-invalid", SeverityBlock,
			"hostname %q is not a valid Kubernetes node name (lower-case letters, digits, '-' and '.'); renaming a shared host is out of scope for PreserveExisting", h)
	}

	// kubelet evicts at imagefs.available < 15% (see the kubelet config in pkg/kubeadm).
	if usedPct, err := strconv.Atoi(f["DISK_USED_PCT"]); err == nil && 100-usedPct < 15 {
		add("disk-low", SeverityBlock,
			"the filesystem of /var/lib has only %d%% free; kubelet would be under DiskPressure at once (imagefs.available < 15%%)", 100-usedPct)
	}

	// GPUs: nothing is exposed that was not listed.
	if p.GPU {
		known := map[string]bool{}
		for _, u := range splitList(f["GPU_UUIDS"], ",") {
			known[strings.ToLower(u)] = true
		}
		busy := map[string][]string{}
		for _, rec := range splitList(f["GPU_BUSY"], ";") {
			if uuid, pid, ok := strings.Cut(rec, ","); ok {
				busy[strings.ToLower(uuid)] = append(busy[strings.ToLower(uuid)], pid)
			}
		}
		switch {
		case len(p.GPUAllowList) == 0:
			add("gpu-allowlist-required", SeverityBlock,
				"this is a GPU node: set spec.safety.gpuAllowList to the UUIDs (nvidia-smi -L) of the GPUs the platform may use; no GPU is exposed otherwise")
		case len(known) == 0:
			add("gpu-allowlist-unknown", SeverityBlock, "nvidia-smi is not available or lists no GPU, so spec.safety.gpuAllowList cannot be checked")
		default:
			for _, g := range p.GPUAllowList {
				key := strings.ToLower(g)
				if !known[key] {
					add("gpu-allowlist-unknown", SeverityBlock, "%s is not a GPU of this host", g)
				} else if pids := busy[key]; len(pids) > 0 {
					add("gpu-allowlist-busy", SeverityBlock,
						"%s is in use by compute process(es) %s; giving it to the platform would disturb that work", g, strings.Join(pids, ", "))
				}
			}
		}
	} else if len(p.GPUAllowList) > 0 {
		add("gpu-allowlist-ignored", SeverityWarn, "spec.safety.gpuAllowList is ignored on a node that is not hardwareType gpu")
	}

	// Informational and advisory findings.
	if f["UFW"] == "active" {
		if p.ManageFirewall {
			add("ufw-active", SeverityInfo, "ufw is active: the provisioner adds (never removes) its own rules and records them in the ledger")
		} else {
			add("ufw-active", SeverityWarn,
				"ufw is active and default-deny: pods will not reach the API server or the internet until these rules exist (or spec.safety.firewall.manage is true): ufw %s",
				strings.Join(RequiredFirewallRules(p), "; ufw "))
		}
	}
	if n, err := strconv.Atoi(f["DOCKER_RUNNING"]); err == nil && n > 0 {
		add("docker-running", SeverityInfo, "%d running Docker container(s): Docker, containerd and their configuration are never touched", n)
	}
	if n, err := strconv.Atoi(f["SWAP"]); err == nil && n > 0 {
		add("swap-on", SeverityInfo, "swap is on: it is left on and kubelet is configured with failSwapOn=false")
	}
	if f["NTP_SYNC"] != "yes" {
		add("clock-not-synchronized", SeverityWarn, "the host clock is not NTP-synchronized; PreserveExisting does not install or reconfigure time synchronization")
	}
	if (f["CONTAINERS_STORAGE"] == "yes" || f["CRIO_STATE"] == "yes") && f["LEDGER"] != "yes" {
		add("container-storage-in-use", SeverityWarn,
			"/var/lib/containers or /var/lib/crio already holds data (podman/buildah?): CRI-O will share it and the provisioner never wipes it")
	}
	return out
}

// Blocking returns the findings that stop provisioning: blocks that the spec
// does not acknowledge. Only ackable blocks can be acknowledged.
func Blocking(findings []Finding, p Params) []Finding {
	var out []Finding //nolint:prealloc // Preserve a nil slice when no findings block provisioning.
	for _, f := range findings {
		if f.Severity != SeverityBlock {
			continue
		}
		if ackable[f.Code] && p.Acknowledged[f.Code] {
			continue
		}
		out = append(out, f)
	}
	return out
}

// RunPreflight executes the preflight through run (one shell script in, its
// stdout out) and returns every finding. The error is a *BlockedError when
// provisioning must not start.
func RunPreflight(run func(script string) (string, error), p Params) ([]Finding, error) {
	out, err := run(PreflightScript())
	if err != nil {
		return nil, fmt.Errorf("PreserveExisting preflight could not read the host state: %w", err)
	}
	findings := Evaluate(ParseFacts(out), p)
	if blocking := Blocking(findings, p); len(blocking) > 0 {
		return findings, &BlockedError{Findings: blocking}
	}
	return findings, nil
}

// listSome joins at most max items and says how many more there are.
func listSome(items []string, max int) string {
	if len(items) <= max {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(items[:max], ", "), len(items)-max)
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
