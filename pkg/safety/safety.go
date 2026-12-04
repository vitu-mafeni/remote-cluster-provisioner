// Package safety implements the PreserveExisting provisioning mode of
// RemoteCluster (spec.safety.mode).
//
// A host that already runs other workloads (a shared GPU server with Docker
// containers, a node with its own firewall, ...) must survive provisioning
// untouched. In this mode the operator:
//
//   - runs a read-only preflight and refuses to start when the host would be
//     disturbed (existing Kubernetes, port or CIDR clashes, busy GPUs, ...);
//   - never runs the destructive steps of the standard flow (kubeadm reset of
//     an existing cluster, killall of runtimes, apt upgrades or removals,
//     time-sync or swap changes, driver/toolkit/CDI changes, package purges);
//   - records everything it creates in a node-side ledger and, after every
//     phase, proves that a baseline of the protected state (Docker/containerd/
//     NVIDIA services and configuration files) did not change;
//   - removes on delete only what the ledger says it added.
package safety

import (
	"fmt"
	"net"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
)

const (
	// ModeStandard is the historical behaviour.
	ModeStandard = "Standard"
	// ModePreserveExisting provisions without disturbing the existing host.
	ModePreserveExisting = "PreserveExisting"

	// LedgerDir is the node-side directory holding the baseline and the ledger.
	LedgerDir = "/var/lib/cnlab-provisioner"

	// DefaultPodSubnet and DefaultServiceSubnet are the ranges kubeadm is
	// configured with (see pkg/kubeadm); the preflight checks them against the
	// host's routes and addresses.
	DefaultPodSubnet     = "10.244.0.0/16"
	DefaultServiceSubnet = "10.96.0.0/12"

	// DriftMarker, AptMarker, CollisionMarker and RefusedMarker prefix the error
	// output of the guards; pkg/kubeadm turns them into typed errors.
	DriftMarker     = "SAFETY-DRIFT"
	AptMarker       = "SAFETY-APT"
	CollisionMarker = "SAFETY-COLLISION"
	RefusedMarker   = "SAFETY-REFUSED"

	// AnnotationHalt is set on the RemoteCluster when the drift guard fired.
	// Provisioning does not continue until a human removes it.
	AnnotationHalt = "infra.dcn.ssu.ac.kr/safety-halt"
)

// DefaultProtectedServices are the systemd units that must not be restarted by
// provisioning. Units that do not exist on the host are ignored.
var DefaultProtectedServices = []string{
	"docker.service",
	"docker.socket",
	"containerd.service",
	"nvidia-fabricmanager.service",
	"nvidia-dcgm.service",
	"nvidia-persistenced.service",
	"ssh.service",
}

// DefaultProtectedFiles are hashed before provisioning and after every phase.
// Entries may be shell globs (no spaces). /etc/ufw/user.rules is deliberately
// absent: the operator may add (never remove) firewall rules there.
var DefaultProtectedFiles = []string{
	"/etc/docker/daemon.json",
	"/etc/containerd/config.toml",
	"/etc/nvidia-container-runtime/config.toml",
	"/usr/local/nvidia/toolkit/*",
	"/etc/cdi/*",
	"/var/run/cdi/*",
	"/usr/bin/runc",
	"/usr/sbin/runc",
	"/usr/bin/containerd",
	"/usr/bin/dockerd",
	"/usr/bin/containerd-shim-runc-v2",
	"/usr/bin/nvidia-ctk",
	"/usr/bin/nvidia-container-runtime",
	"/usr/bin/nvidia-container-cli",
	"/lib/systemd/system/docker.service",
	"/lib/systemd/system/docker.socket",
	"/lib/systemd/system/containerd.service",
	"/etc/ufw/before.rules",
	"/etc/ufw/before6.rules",
	"/etc/ufw/after.rules",
	"/etc/ufw/after6.rules",
	"/etc/ufw/ufw.conf",
	"/etc/default/ufw",
	"/etc/ssh/sshd_config",
}

// SkippedPackageVariants are the Porch PackageVariants that are never created
// in PreserveExisting mode. None: the GPU Operator IS deployed (its node
// feature discovery and GPU feature discovery labels are what the rest of the
// platform keys on), but with GPUOperatorSafeValuesSource applied, see below.
var SkippedPackageVariants = []string{}

// GPUOperatorVariant is the PackageVariant that carries the GPU Operator HelmRelease.
const GPUOperatorVariant = "gpu-operator-variant"

// GPUOperatorMutatorImage is the KRM function that runs GPUOperatorSafeValuesSource.
const GPUOperatorMutatorImage = "ghcr.io/kptdev/krm-functions-catalog/starlark:v0.5.0"

// GPUOperatorSafeValuesSource is a Starlark program (for the kpt starlark function) that is added to the
// gpu-operator PackageVariant pipeline in PreserveExisting mode. The chart defaults install a driver and a
// container toolkit, replace the node's device plugin and may change MIG mode: on a host that already has
// its own driver, its own NVIDIA container runtimes (Docker's daemon.json points at them) and running GPU
// workloads, all four would reach into the host. The package itself is not edited: the function forces the
// four components (and a second DCGM engine next to the host's own) off in whatever HelmRelease the package
// ships, and runs the operator's own pods under the nvidia-legacy runtime class, so it keeps working when the
// package changes.
const GPUOperatorSafeValuesSource = `def safe(resources):
  for r in resources:
    if r.get("kind") != "HelmRelease" or r.get("metadata", {}).get("name") != "gpu-operator":
      continue
    values = r.setdefault("spec", {}).setdefault("values", {})
    for c in ["driver", "toolkit", "devicePlugin", "migManager", "dcgm"]:
      comp = values.setdefault(c, {})
      comp["enabled"] = False
    # The host's toolkit runs the "nvidia" class in CDI mode, and with the toolkit pod off nothing writes the CDI
    # spec, so the operator's own pods (validator, DCGM exporter) would stop with "unresolvable CDI device".
    # The legacy class reads NVIDIA_VISIBLE_DEVICES, like the platform's own GPU pods.
    values.setdefault("operator", {})["runtimeClass"] = "nvidia-legacy"

safe(ctx.resource_list["items"])
`

var (
	unitRE = regexp.MustCompile(`^[A-Za-z0-9@._:-]{1,100}\.(service|socket|timer|mount|path)$`)
	fileRE = regexp.MustCompile(`^/[A-Za-z0-9._@:+*?/-]{1,200}$`)
	gpuRE  = regexp.MustCompile(`^GPU-[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)
	nameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)
	// excludeRE: a plain absolute path (it ends up in a dpkg option and a shell test).
	excludeRE = regexp.MustCompile(`^/[A-Za-z0-9._@:+/-]{1,200}$`)
)

// Params is the safety configuration of one node, derived from the spec and
// validated: every list value ends up in shell scripts.
type Params struct {
	NodeType       string
	GPU            bool
	DisableVPN     bool
	GPUAllowList   []string
	PodSubnet      string
	ServiceSubnet  string
	Services       []string
	Files          []string
	Acknowledged   map[string]bool
	ManageFirewall bool
	PodToHostPorts []int32
	APIServerCIDRs []string
	SkipVariants   []string
	// RuntimeExcludePaths are files of the runtime package that are not installed.
	RuntimeExcludePaths []string
}

// Enabled reports whether c asks for PreserveExisting mode.
func Enabled(c *infrav1.RemoteCluster) bool {
	return c != nil && c.Spec.Safety != nil && c.Spec.Safety.Mode == ModePreserveExisting
}

// ParamsFor validates c.Spec.Safety and returns the node's Params.
func ParamsFor(c *infrav1.RemoteCluster) (Params, error) {
	p := Params{
		NodeType:      c.Spec.NodeInfo.NodeType,
		GPU:           strings.EqualFold(c.Spec.NodeInfo.HardwareType, "gpu"),
		DisableVPN:    c.Spec.DisableVPN,
		PodSubnet:     DefaultPodSubnet,
		ServiceSubnet: DefaultServiceSubnet,
		Acknowledged:  map[string]bool{},
	}
	s := c.Spec.Safety
	if s == nil {
		s = &infrav1.SafetyConfig{}
	}

	for _, g := range s.GPUAllowList {
		if !gpuRE.MatchString(g) {
			return p, fmt.Errorf("spec.safety.gpuAllowList: %q is not a GPU UUID (GPU-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx; see nvidia-smi -L)", g)
		}
		// nvidia-smi prints lower-case hex; compare case-insensitively.
		p.GPUAllowList = append(p.GPUAllowList, "GPU-"+strings.ToLower(g[4:]))
	}

	p.Services = dedupe(DefaultProtectedServices)
	for _, u := range s.ProtectedServices {
		if !unitRE.MatchString(u) {
			return p, fmt.Errorf("spec.safety.protectedServices: %q is not a systemd unit name", u)
		}
		p.Services = append(p.Services, u)
	}
	p.Services = dedupe(p.Services)

	p.Files = dedupe(DefaultProtectedFiles)
	for _, f := range s.ProtectedFiles {
		if !fileRE.MatchString(f) || strings.Contains(f, "..") {
			return p, fmt.Errorf("spec.safety.protectedFiles: %q is not an absolute path or glob (letters, digits and ._@:+*?/- only)", f)
		}
		p.Files = append(p.Files, f)
	}
	p.Files = dedupe(p.Files)

	for _, code := range s.AcknowledgedFindings {
		p.Acknowledged[strings.TrimSpace(code)] = true
	}
	p.SkipVariants = dedupe(append(append([]string{}, SkippedPackageVariants...), s.SkipPackageVariants...))
	for _, v := range s.SkipPackageVariants {
		if !nameRE.MatchString(v) {
			return p, fmt.Errorf("spec.safety.skipPackageVariants: %q is not a valid object name", v)
		}
	}

	for _, f := range s.RuntimeExcludePaths {
		if !excludeRE.MatchString(f) || strings.Contains(f, "..") || strings.HasSuffix(f, "/") {
			return p, fmt.Errorf("spec.safety.runtimeExcludePaths: %q is not an absolute file path (letters, digits and ._@:+/- only)", f)
		}
		p.RuntimeExcludePaths = append(p.RuntimeExcludePaths, f)
	}
	p.RuntimeExcludePaths = dedupe(p.RuntimeExcludePaths)

	if fw := s.Firewall; fw != nil {
		p.ManageFirewall = fw.Manage
		p.PodToHostPorts = fw.PodToHostPorts
		for _, cidr := range fw.APIServerCIDRs {
			if _, _, err := net.ParseCIDR(cidr); err != nil {
				return p, fmt.Errorf("spec.safety.firewall.apiServerCIDRs: %q is not a CIDR", cidr)
			}
			p.APIServerCIDRs = append(p.APIServerCIDRs, cidr)
		}
		for _, port := range fw.PodToHostPorts {
			if port < 1 || port > 65535 {
				return p, fmt.Errorf("spec.safety.firewall.podToHostPorts: %d is not a TCP port", port)
			}
		}
	}
	if len(p.PodToHostPorts) == 0 {
		p.PodToHostPorts = []int32{6443, 10250}
	}
	return p, nil
}

func dedupe(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}

// BlockedError is returned when the preflight finds something that would make
// provisioning disturb the host. Nothing on the host has been changed.
type BlockedError struct {
	Findings []Finding
}

func (e *BlockedError) Error() string {
	// The text ends up in a status message of bounded length (and in logs): the codes come first so
	// that every blocking finding is visible even when the details are cut off. The operator log
	// carries each finding in full.
	codes := make([]string, 0, len(e.Findings))
	for _, f := range e.Findings {
		codes = append(codes, f.Code)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "PreserveExisting preflight blocked provisioning (nothing was changed on the host) by %d finding(s): %s", len(e.Findings), strings.Join(codes, ", "))
	for _, f := range e.Findings {
		b.WriteString("; [" + f.Code + "] " + shorten(f.Message, 150))
	}
	return b.String()
}

// shorten cuts s to at most n bytes on a rune boundary and marks the cut.
func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}

// DriftError is returned when a protected part of the host changed while a
// provisioning phase ran. Provisioning stops at once.
type DriftError struct {
	Phase  string
	Detail string
}

func (e *DriftError) Error() string {
	return fmt.Sprintf("PreserveExisting drift guard: protected host state changed during phase %q: %s", e.Phase, strings.TrimSpace(e.Detail))
}

// RefusedError is returned when a step refused to continue because continuing
// would disturb the host (the apt plan guard, a file collision, a toolkit
// directory that must not be written). The host is intact; a human has to
// resolve the cause.
type RefusedError struct {
	Phase  string
	Detail string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("PreserveExisting refused to continue in phase %q (the host is intact): %s", e.Phase, strings.TrimSpace(e.Detail))
}

// Excerpt returns the output from the first line containing one of markers to
// the end, shortened, so that errors stay readable. Without a marker it returns
// the tail of the output.
func Excerpt(output string, markers ...string) string {
	start := -1
	for _, m := range markers {
		if i := strings.Index(output, m); i >= 0 && (start < 0 || i < start) {
			start = i
		}
	}
	if start < 0 {
		start = 0
	}
	out := strings.TrimSpace(output[start:])
	const limit = 1500
	if len(out) > limit {
		out = out[:limit] + " ..."
	}
	return out
}
