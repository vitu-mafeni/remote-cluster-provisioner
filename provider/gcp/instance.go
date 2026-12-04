package gcp

import (
	"context"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"

	"cloud.google.com/go/compute/apiv1/computepb"
	"google.golang.org/protobuf/proto"

	mlv1alpha1 "dcn.ssu.ac.kr/infra/api/ml/v1alpha1"
	pkgruntime "dcn.ssu.ac.kr/infra/pkg/runtime"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
	onprem "dcn.ssu.ac.kr/infra/provider/onprem"
)

// ProvisionResult contains the data returned after a launch (mirrors
// aws.ProvisionResult).
type ProvisionResult struct {
	// InstanceID is the GCE instance name (unique within the zone), which is what
	// every later call (get/delete) takes.
	InstanceID string
	VpnIP      string
	PublicKey  string
	// Adopted is true when ProvisionInstance found an instance already launched
	// for this NodeProvision (by name and UID label) and did NOT allocate a VPN
	// peer or launch another one. VpnIP/PublicKey are then empty: the caller must
	// recover the peer recorded for that instance.
	Adopted bool
	// Zone is the zone the instance lives in (it differs from
	// spec.gcpConfig.zone when the zone fell back after a capacity error).
	Zone string
}

// projectOf is the GCP project of the node: the spec's, else the key's.
func projectOf(np *mlv1alpha1.NodeProvision, creds Credentials) string {
	if np.Spec.GCPConfig != nil && np.Spec.GCPConfig.ProjectID != "" {
		return np.Spec.GCPConfig.ProjectID
	}
	return creds.ProjectID
}

func zoneOf(np *mlv1alpha1.NodeProvision) string {
	if np.Status.Zone != "" {
		return np.Status.Zone // where the instance actually landed
	}
	if np.Spec.GCPConfig == nil {
		return ""
	}
	return np.Spec.GCPConfig.Zone
}

// lookupInstance fetches the instance named name; owned reports whether its UID
// label matches uid. A missing instance is (nil, false, nil).
func lookupInstance(ctx context.Context, c computeAPI, project, zone, name, uid string) (inst *computepb.Instance, owned bool, err error) {
	inst, err = c.GetInstance(ctx, project, zone, name)
	if err != nil {
		if IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return inst, inst.GetLabels()[LabelUID] == sanitizeLabelValue(uid) || (uid == "" && inst.GetLabels()[LabelUID] == ""), nil
}

// FindInstance returns the name and zone of the instance launched for this
// NodeProvision (matched by its deterministic name AND the UID label), or "" when
// there is none or the zone was never resolved. With zoneFallback the instance may
// be in any zone of the region, so all of them are searched. An instance of that
// name that belongs to something else is reported as absent: it is never adopted
// or deleted.
func FindInstance(ctx context.Context, np *mlv1alpha1.NodeProvision, creds Credentials) (string, string, error) {
	project := projectOf(np, creds)
	if zoneOf(np) == "" || project == "" {
		return "", "", nil
	}
	c, err := newClient(ctx, creds)
	if err != nil {
		return "", "", fmt.Errorf("creating GCE client: %w", err)
	}
	defer c.Close() //nolint:errcheck
	name := InstanceName(np)
	zones, err := instanceSearchZones(ctx, c, project, np)
	if err != nil {
		return "", "", err
	}
	for _, zone := range zones {
		inst, owned, err := lookupInstance(ctx, c, project, zone, name, string(np.UID))
		if err != nil {
			return "", "", fmt.Errorf("looking up instance %s in %s: %w", name, zone, err)
		}
		if inst != nil && owned {
			return name, zone, nil
		}
	}
	return "", "", nil
}

// ProvisionInstance performs the full GCE provisioning workflow (the VPN steps
// are skipped when np.Spec.DisableVPN is set, in which case vpnServerClient may
// be nil):
//
//  0. Look for an instance with this NodeProvision's deterministic name. One that
//     carries its UID label is returned with Adopted=true and NOTHING else is
//     done (no VPN peer, no launch); one without it is ErrInstanceNameTaken.
//  1. Ensure the node's firewall rules (idempotent; no VPN server contact).
//  2. VPN mode: allocate a VPN IP, generate a WireGuard keypair, register the peer.
//  3. Render the startup script and insert the instance with it.
//
// Contract for callers (same as ProvisionEC2Node):
//   - Once a VPN peer is registered every error return also carries a non-nil
//     *ProvisionResult holding VpnIP/PublicKey so the caller can persist them and
//     release the peer later. The script is rendered and validated before any
//     peer is registered or the instance is inserted; invalid parameters fail
//     the call without side effects.
//   - The instance is labelled with the NodeProvision UID at insert and the
//     insert carries a requestId derived from the UID and
//     Status.ProvisionRetryCount (RequestIDForAttempt): a retry of the same
//     attempt is idempotent, a relaunch after a failed attempt is a new request.
//   - A 409 from the insert (an instance of that name appeared meanwhile) releases
//     the peer registered for this attempt and returns an error wrapping
//     ErrInstanceAlreadyLaunched with an EMPTY, non-nil result: requeue without
//     counting a failure; the next reconcile adopts the instance (step 0).
//   - The caller must persist ProvisionResult.InstanceID immediately.
func ProvisionInstance(
	ctx context.Context,
	np *mlv1alpha1.NodeProvision,
	creds Credentials,
	sshPublicKey []byte,
	vpnServerClient *sshhelper.Client,
	nc *mlv1alpha1.NodeProvisionNetConfig,
	runtimeCfg pkgruntime.Config,
) (*ProvisionResult, error) {
	name := np.Name
	noVPN := np.Spec.DisableVPN
	log.Printf("[INFO] NodeProvision/%s: GCP validation successful", name)

	// ── Parse + validate everything that needs no side effects first ───────
	if err := ValidateGCPConfig(np.Spec); err != nil {
		return nil, Permanent(err)
	}
	clean := strings.TrimPrefix(nc.Spec.SoftwareConfig.KubernetesVersion, "v")
	parts := strings.Split(clean, ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf("invalid kubernetes version: %s", nc.Spec.SoftwareConfig.KubernetesVersion)
	}
	crioVersion := fmt.Sprintf("%s.%s", parts[0], parts[1])

	params := StartupParams(np, nc.Status.ClusterJoinCommand, clean, crioVersion, runtimeCfg, "", "")
	insecureHosts, err := onprem.InsecureRegistryHosts(nc.Spec.SoftwareConfig)
	if err != nil {
		return nil, fmt.Errorf("NodeProvisionNetConfig softwareConfig.%w", err)
	}
	params.InsecureRegistries = insecureHosts
	dry := params
	if !noVPN {
		dry.WGConfig = "[Interface]\n"
		dry.VpnIP = "10.0.0.1"
	}
	if _, err := BuildStartupScript(dry); err != nil {
		return nil, fmt.Errorf("building startup script: %w", err)
	}
	sshKeys, err := SSHKeysMetadata(SSHUser(np.Spec.SSHUsernameOverride), sshPublicKey)
	if err != nil {
		return nil, err
	}
	var vpnRange string
	if !noVPN {
		if nc.Spec.VPNRange == nil || *nc.Spec.VPNRange == "" {
			return nil, fmt.Errorf("NodeProvisionNetConfig has no vpnRange configured")
		}
		vpnRange = *nc.Spec.VPNRange
		if vpnServerClient == nil {
			return nil, fmt.Errorf("VPN server connection is required unless spec.disableVPN is set")
		}
	}

	project := projectOf(np, creds)
	cfg := np.Spec.GCPConfig
	instance := InstanceName(np)
	plan := firewallPlan{
		Instance:    instance,
		NoVPN:       noVPN,
		SSHSources:  cfg.FirewallSourceRanges,
		Description: fmt.Sprintf("%s: NodeProvision %s/%s (uid %s)", firewallOwnerMarker, np.Namespace, np.Name, np.UID),
		WGPort:      parsePort(nc.Spec.VPNServerPublicConfig.VPNPort, defaultWGUDP),
		VPNServerIP: nc.Spec.VPNServerPublicConfig.PublicIP,
	}
	plan.NetProject, plan.NetworkName = ParseNetworkRef(project, cfg.Network)
	// Fail on an unusable plan (e.g. a VPN server given as a hostname) before
	// anything is created.
	if _, err := desiredFirewalls(plan); err != nil {
		return nil, err
	}
	if _, err := buildInstance(np, project, instance, "", sshKeys); err != nil {
		return nil, err
	}

	c, err := newClient(ctx, creds)
	if err != nil {
		return nil, fmt.Errorf("creating GCE client: %w", err)
	}
	defer c.Close() //nolint:errcheck

	// ── Adopt an instance a previous (crashed) attempt already launched ────
	// MUST come before any VPN peer is allocated: adopting needs no new peer, and
	// registering one first would leak it.
	existing, owned, err := lookupInstance(ctx, c, project, cfg.Zone, instance, string(np.UID))
	if err != nil {
		return nil, apiErrorf(err, "checking for an existing instance")
	}
	if existing != nil {
		if !owned {
			return nil, fmt.Errorf("%w: instance %q in zone %s", ErrInstanceNameTaken, instance, cfg.Zone)
		}
		log.Printf("[INFO] NodeProvision/%s: adopting existing GCE instance %s (no VPN peer allocated)", name, instance)
		return &ProvisionResult{InstanceID: instance, Adopted: true, Zone: cfg.Zone}, nil
	}
	if fallbackEnabled(cfg) {
		// A previous pass may have landed the instance in another zone of the region.
		others, zerr := regionZones(ctx, c, project, cfg.Zone, false)
		if zerr != nil {
			return nil, zerr
		}
		for _, z := range others {
			inst, own, lerr := lookupInstance(ctx, c, project, z, instance, string(np.UID))
			if lerr != nil {
				return nil, apiErrorf(lerr, "checking for an existing instance in zone %s", z)
			}
			if inst != nil && own {
				log.Printf("[INFO] NodeProvision/%s: adopting existing GCE instance %s in zone %s (no VPN peer allocated)", name, instance, z)
				return &ProvisionResult{InstanceID: instance, Adopted: true, Zone: z}, nil
			}
		}
	}

	// ── Zone preflight: machine type, GPU, boot disk type ───────────────────
	// Before any firewall rule or VPN peer exists, so a configuration that can
	// never launch fails without side effects.
	exhausted := exhaustedSet(np)
	// Snapshot: the exhausted-zone hook may update np.Status in place while we loop.
	priorExhausted := append([]string(nil), np.Status.ExhaustedZones...)
	cands, err := zoneCandidates(ctx, c, project, np, exhausted)
	if err != nil {
		return nil, err
	}
	if len(cands) == 0 {
		// Every candidate was recorded as exhausted by an earlier part of this pass
		// (e.g. before a controller restart): nothing is left to try.
		return nil, noCapacity(np, np.Status.ExhaustedZones, nil)
	}
	lp0, err := preflight(ctx, c, project, np, cands[0])
	if err != nil {
		return nil, err
	}
	log.Printf("[INFO] NodeProvision/%s: zone candidates %s", name, strings.Join(cands, ", "))

	// ── Firewall rules (no VPN server involved; cleaned up on deletion) ─────
	// Without a VPN and without explicit ranges the controller and control plane
	// reach the node from its own network: allow the node's subnetwork too, or a
	// VPC that is not RFC1918 (e.g. 172.168.0.0/16) would lock them out.
	if noVPN && len(plan.SSHSources) == 0 {
		plan.SSHSources = defaultMgmtSources(ctx, c, project, cfg)
	}
	if err := ensureFirewalls(ctx, c, plan); err != nil {
		if !IsPermissionDenied(err) {
			return nil, err
		}
		// Same stance as the AWS security-group step: not being allowed to edit
		// firewall rules is not fatal (they may be managed centrally).
		log.Printf("[WARN] NodeProvision/%s: could not ensure firewall rules, continuing: %v", name, err)
	}

	var vpnIP, publicKey string
	if noVPN {
		log.Printf("[INFO] NodeProvision/%s: spec.disableVPN set — skipping VPN allocation", name)
	} else {
		peer, err := onprem.AllocateAndRegisterVPNPeer(
			ctx, vpnServerClient, vpnRange,
			nc.Status.UsedIPAddresses,
			nc.Spec.VPNServerPublicConfig.PublicIP,
			parsePort(nc.Spec.VPNServerPublicConfig.VPNPort, defaultWGUDP),
		)
		if err != nil {
			return nil, err
		}
		vpnIP, publicKey = peer.IP, peer.PublicKey
		params.WGConfig = peer.WGConfig
		params.VpnIP = vpnIP
		log.Printf("[INFO] NodeProvision/%s: VPN peer registered (vpnIP=%s)", name, vpnIP)
	}
	// vpnResult carries the VPN allocation so the caller can persist it even if
	// the launch fails — preventing orphaned peers on retry.
	vpnResult := &ProvisionResult{VpnIP: vpnIP, PublicKey: publicKey}

	script, err := BuildStartupScript(params)
	if err != nil {
		return vpnResult, fmt.Errorf("building startup script: %w", err)
	}
	attempt := np.Status.ProvisionRetryCount

	// requestFor gives each distinct request its own requestId (the server replays
	// a failed operation for a reused id): the plain attempt id for the named zone
	// and the preferred disk type, a variant otherwise.
	requestFor := func(zone string, diskIdx int, diskType string) string {
		variant := ""
		if zone != cfg.Zone {
			variant = zone
		}
		if diskIdx > 0 {
			variant += "/" + diskType
		}
		if variant == "" {
			return RequestIDForAttempt(string(np.UID), attempt)
		}
		return RequestIDForVariant(string(np.UID), attempt, variant)
	}
	// tryZone inserts the instance in zone, with the one-shot disk type fallback.
	tryZone := func(zone string, lp *launchPlan) error {
		tried := map[string]bool{}
		diskType := lp.DiskType
		for {
			tried[diskType] = true
			instProto, berr := buildInstanceWith(np, project, instance, script, sshKeys, launchPlan{DiskType: diskType, GPUCount: lp.GPUCount, Zone: zone})
			if berr != nil {
				return Permanent(berr)
			}
			ierr := c.InsertInstance(ctx, project, zone, requestFor(zone, len(tried)-1, diskType), instProto)
			if ierr == nil {
				return nil
			}
			// Google adds machine series faster than any table: when the disk type is
			// rejected for this machine type, try the next candidate ONCE. This is part
			// of the same provisioning attempt, not a retry of it.
			if cfg.BootDiskType == "" && len(tried) == 1 && isDiskTypeMismatch(ierr) {
				if next := nextDiskFallback(tried, lp.Offered); next != "" && diskFits(lp.Offered[next], diskSizeGB(cfg)) {
					log.Printf("[WARN] NodeProvision/%s: boot disk type %s was rejected for %s (%v); retrying once with %s",
						name, diskType, np.Spec.InstanceType, ierr, next)
					diskType = next
					continue
				}
			}
			return ierr
		}
	}

	exhaustedNow := make([]string, 0, len(cands)) // zones that had no capacity during this call
	var lastErr error
	capacityZones := 0 // of those, zones with a real capacity shortage (not "unsupported here")
	usedZone := ""
	for zi, zone := range cands {
		lp := lp0
		if zi > 0 {
			if lp, err = preflight(ctx, c, project, np, zone); err != nil {
				return vpnResult, err
			}
		}
		log.Printf("[INFO] NodeProvision/%s: Creating GCE instance %s (machineType=%s zone=%s boot disk %s: %s)",
			name, instance, np.Spec.InstanceType, zone, lp.DiskType, lp.Reason)
		err = tryZone(zone, lp)
		if err == nil {
			usedZone = zone
			break
		}
		if IsAlreadyExists(err) {
			// An instance of this name exists but the lookup above did not see it
			// (created concurrently). The peer registered for THIS attempt will
			// never be used: release it and let the next reconcile adopt.
			if publicKey != "" {
				if rerr := onprem.UnregisterVPNPeer(vpnServerClient, publicKey); rerr != nil {
					log.Printf("[WARN] NodeProvision/%s: could not release VPN peer %s after a 409 on insert: %v", name, publicKey, rerr)
				}
			}
			return &ProvisionResult{}, fmt.Errorf("%w: insert: %v", ErrInstanceAlreadyLaunched, err)
		}
		if IsPermanent(err) {
			return vpnResult, err
		}
		if !IsZoneCapacityError(err) {
			wrapped := apiErrorf(err, "launching GCE instance")
			if permanentAPIError(err) || isDiskTypeMismatch(err) {
				wrapped = Permanent(wrapped)
			}
			return vpnResult, wrapped
		}
		// Capacity (or "not supported in this zone"): clean the zone, remember it,
		// and go on with the next candidate. Not a provisioning retry.
		log.Printf("[WARN] NodeProvision/%s: zone %s has no capacity for %s: %v", name, zone, np.Spec.InstanceType, err)
		if cerr := cleanupZoneAttempt(ctx, c, project, zone, instance, string(np.UID)); cerr != nil {
			return vpnResult, apiErrorf(cerr, "cleaning up zone %s after a capacity error", zone)
		}
		notifyZoneExhausted(ctx, zone)
		exhaustedNow = append(exhaustedNow, zone)
		lastErr = err
		if Classify(err) != KindUnsupportedConfig {
			capacityZones++
		}
	}
	if usedZone == "" {
		all := uniqueZones(append(append([]string(nil), priorExhausted...), exhaustedNow...))
		if capacityZones == 0 && len(priorExhausted) == 0 {
			// Every zone said this configuration is not supported there (not a
			// capacity shortage): waiting will not change that.
			return vpnResult, Permanent(&apiError{
				msg:   fmt.Sprintf("launching GCE instance (tried zone(s) %s): %s", strings.Join(all, ", "), Describe(lastErr)),
				cause: lastErr,
			})
		}
		return vpnResult, noCapacity(np, all, lastErr)
	}
	vpnResult.InstanceID = instance
	vpnResult.Zone = usedZone
	log.Printf("[INFO] NodeProvision/%s: GCE instance %s created in zone %s", name, instance, usedZone)
	return vpnResult, nil
}

// noCapacity builds the "every zone exhausted" error for np.
func noCapacity(np *mlv1alpha1.NodeProvision, zones []string, last error) error {
	cfg := np.Spec.GCPConfig
	region, _ := RegionOfZone(cfg.Zone)
	e := &NoCapacityError{Machine: np.Spec.InstanceType, Region: region, Zones: zones, Fallback: fallbackEnabled(cfg), Last: last}
	if a := cfg.Accelerator; a != nil {
		e.Accelerator = a.Type
	}
	if len(e.Zones) == 0 {
		e.Zones = []string{cfg.Zone}
	}
	return e
}

// buildInstance assembles the Instances.Insert body. script may be empty for a
// dry build (the real one is rendered after a VPN peer exists).
func buildInstance(np *mlv1alpha1.NodeProvision, project, instance, script, sshKeys string) (*computepb.Instance, error) {
	lp := launchPlan{DiskType: diskPDBalanced}
	if s, _ := lookupSeries(np.Spec.InstanceType); len(s.BootDisks) > 0 {
		lp.DiskType = s.BootDisks[0]
	}
	if cfg := np.Spec.GCPConfig; cfg != nil && cfg.BootDiskType != "" {
		lp.DiskType = diskTypeName(cfg.BootDiskType)
	}
	return buildInstanceWith(np, project, instance, script, sshKeys, lp)
}

// launchPlan carries what the zone preflight decided.
type launchPlan struct {
	// DiskType is the boot disk type name (e.g. "hyperdisk-balanced").
	DiskType string
	// GPUCount is the guestAccelerators count, used when an accelerator is set.
	GPUCount int32
	// Zone overrides spec.gcpConfig.zone (zone fallback); "" = the spec's zone.
	Zone string
	// Offered, Reason: preflight output (unused by buildInstanceWith).
	Offered map[string]*computepb.DiskType
	Reason  string
}

// diskSizeGB is the boot disk size in GB.
func diskSizeGB(cfg *mlv1alpha1.GCPConfig) int64 {
	if cfg.BootDiskSizeGB > 0 {
		return int64(cfg.BootDiskSizeGB)
	}
	return DefaultBootDiskGB
}

// diskFits reports whether size meets the disk type's minimum.
func diskFits(d *computepb.DiskType, size int64) bool { return size >= minDiskGB(d) }

// preflight checks, against the zone, everything the instance body depends on:
// the machine type exists (naming the zones that offer it when not), is x86_64,
// the accelerator is consistent with the machine's GPUs, and which boot disk
// type to use. Its errors are permanent: retrying cannot change them.
func preflight(ctx context.Context, c computeAPI, project string, np *mlv1alpha1.NodeProvision, zone string) (*launchPlan, error) {
	cfg := np.Spec.GCPConfig
	mtName := np.Spec.InstanceType
	region, _ := RegionOfZone(zone)

	mt, err := c.GetMachineType(ctx, project, zone, mtName)
	if err != nil {
		if IsNotFound(err) {
			nf := Permanent(fmt.Errorf("machine type %s is not available in zone %s", mtName, zone))
			return nil, withOfferingZones(ctx, c, project, region, zone, mtName, nf)
		}
		return nil, apiErrorf(err, "checking machine type %s in zone %s", mtName, zone)
	}
	if strings.EqualFold(mt.GetArchitecture(), "ARM64") {
		return nil, Permanent(fmt.Errorf("machine type %q is an Arm shape; only x86_64 machine types are supported", mtName))
	}

	lp := &launchPlan{Zone: zone}
	if a := cfg.Accelerator; a != nil && a.Type != "" {
		if _, err := c.GetAcceleratorType(ctx, project, zone, a.Type); err != nil {
			if IsNotFound(err) {
				return nil, Permanent(fmt.Errorf("accelerator type %s is not available in zone %s", a.Type, zone))
			}
			return nil, apiErrorf(err, "checking accelerator type %s in zone %s", a.Type, zone)
		}
		if HasImpliedGPU(mtName) {
			n := builtinGPUCount(mt)
			switch {
			case n > 0 && a.Count > 0 && a.Count != n:
				return nil, Permanent(fmt.Errorf("spec.gcpConfig.accelerator.count is %d but machine type %s has %d GPU(s): the %s licence count must equal the machine's GPU count", a.Count, mtName, n, a.Type))
			case n > 0:
				lp.GPUCount = n
			case a.Count > 0:
				lp.GPUCount = a.Count // the API did not report the machine's GPUs
			default:
				return nil, Permanent(fmt.Errorf("cannot tell how many GPUs machine type %s has: set spec.gcpConfig.accelerator.count to the machine's GPU count", mtName))
			}
		} else {
			lp.GPUCount = a.Count
			if lp.GPUCount <= 0 {
				lp.GPUCount = 1
			}
		}
	}

	dts, err := c.ListDiskTypes(ctx, project, zone)
	if err != nil {
		return nil, apiErrorf(err, "listing disk types of zone %s", zone)
	}
	offered := map[string]*computepb.DiskType{}
	for _, d := range dts {
		if st := d.GetDeprecated().GetState(); st == "DELETED" || st == "OBSOLETE" {
			continue
		}
		offered[d.GetName()] = d
	}
	cands, reason, err := bootDiskCandidates(mtName, cfg.BootDiskType, offered, zone)
	if err != nil {
		return nil, err
	}
	size := diskSizeGB(cfg)
	if min := minDiskGB(offered[cands[0]]); size < min {
		return nil, Permanent(fmt.Errorf("spec.gcpConfig.bootDiskSizeGB %d is below the %d GB minimum of disk type %s: raise bootDiskSizeGB", size, min, cands[0]))
	}
	lp.DiskType, lp.Offered, lp.Reason = cands[0], offered, reason
	return lp, nil
}

func buildInstanceWith(np *mlv1alpha1.NodeProvision, project, instance, script, sshKeys string, lp launchPlan) (*computepb.Instance, error) {
	cfg := np.Spec.GCPConfig
	if cfg == nil {
		return nil, fmt.Errorf("spec.gcpConfig is required for GCP provider")
	}
	zone := cfg.Zone
	if lp.Zone != "" {
		zone = lp.Zone
	}
	region, ok := RegionOfZone(zone)
	if !ok {
		return nil, fmt.Errorf("spec.gcpConfig.zone %q is not a valid zone name", zone)
	}
	if cfg.SourceImage == "" && cfg.SourceSnapshot == "" {
		return nil, fmt.Errorf("spec.gcpConfig.sourceImage and sourceSnapshot are both empty (defaults were not resolved)")
	}
	if cfg.SourceImage != "" && cfg.SourceSnapshot != "" {
		return nil, fmt.Errorf("spec.gcpConfig.sourceImage and sourceSnapshot are mutually exclusive")
	}
	initParams := &computepb.AttachedDiskInitializeParams{}
	if cfg.SourceSnapshot != "" {
		snap, err := SnapshotResource(project, cfg)
		if err != nil {
			return nil, err
		}
		initParams.SourceSnapshot = proto.String(snap)
	} else {
		image, err := ImageResource(project, cfg)
		if err != nil {
			return nil, err
		}
		initParams.SourceImage = proto.String(image)
	}

	diskGB := diskSizeGB(cfg)
	diskType := diskTypeURL(project, zone, lp.DiskType)

	netProject, netName := ParseNetworkRef(project, cfg.Network)
	nic := &computepb.NetworkInterface{
		Network: proto.String(fmt.Sprintf("projects/%s/global/networks/%s", netProject, netName)),
	}
	if cfg.Subnetwork != "" {
		subProject, subRegion, subName, err := ParseSubnetworkRef(netProject, region, cfg.Subnetwork)
		if err != nil {
			return nil, err
		}
		nic.Subnetwork = proto.String(fmt.Sprintf("projects/%s/regions/%s/subnetworks/%s", subProject, subRegion, subName))
	}
	if nt := nicTypeFor(np.Spec.InstanceType); nt != "" {
		nic.NicType = proto.String(nt)
	}
	if !cfg.DisableExternalIP {
		// Ephemeral external IPv4, like AssociatePublicIpAddress on EC2.
		nic.AccessConfigs = []*computepb.AccessConfig{{
			Name: proto.String("External NAT"),
			Type: proto.String("ONE_TO_ONE_NAT"),
		}}
	}

	labels := instanceLabels(np)
	tags := []string{NodeTag(instance)}
	seen := map[string]bool{tags[0]: true}
	for _, t := range cfg.NetworkTags {
		if !seen[t] {
			seen[t] = true
			tags = append(tags, t)
		}
	}

	// enable-oslogin=FALSE: with OS Login on (project/org default) the guest agent
	// ignores ssh-keys metadata and the controller could not log in.
	items := []*computepb.Items{
		{Key: proto.String("ssh-keys"), Value: proto.String(sshKeys)},
		{Key: proto.String("enable-oslogin"), Value: proto.String("FALSE")},
	}
	if script != "" {
		items = append([]*computepb.Items{{Key: proto.String("startup-script"), Value: proto.String(script)}}, items...)
	}

	initParams.DiskSizeGb = proto.Int64(diskGB)
	initParams.DiskType = proto.String(diskType)
	initParams.Labels = labels

	inst := &computepb.Instance{
		Name:        proto.String(instance),
		Description: proto.String(fmt.Sprintf("%s: NodeProvision %s/%s", firewallOwnerMarker, np.Namespace, np.Name)),
		MachineType: proto.String(fmt.Sprintf("zones/%s/machineTypes/%s", zone, np.Spec.InstanceType)),
		Labels:      labels,
		Tags:        &computepb.Tags{Items: tags},
		Disks: []*computepb.AttachedDisk{{
			Boot:             proto.Bool(true),
			AutoDelete:       proto.Bool(true),
			Type:             proto.String("PERSISTENT"),
			InitializeParams: initParams,
		}},
		NetworkInterfaces: []*computepb.NetworkInterface{nic},
		Metadata:          &computepb.Metadata{Items: items},
	}

	if a := cfg.Accelerator; a != nil && a.Type != "" {
		count := lp.GPUCount
		if count <= 0 {
			count = a.Count
		}
		if count <= 0 {
			count = 1
		}
		inst.GuestAccelerators = []*computepb.AcceleratorConfig{{
			AcceleratorType:  proto.String(fmt.Sprintf("zones/%s/acceleratorTypes/%s", zone, a.Type)),
			AcceleratorCount: proto.Int32(count),
		}}
	}
	inst.Scheduling = schedulingFor(np.Spec.InstanceType, cfg)

	if cfg.ServiceAccountEmail != "" {
		scopes := cfg.ServiceAccountScopes
		if len(scopes) == 0 {
			scopes = []string{"https://www.googleapis.com/auth/cloud-platform"}
		}
		inst.ServiceAccounts = []*computepb.ServiceAccount{{
			Email:  proto.String(cfg.ServiceAccountEmail),
			Scopes: scopes,
		}}
	}
	return inst, nil
}

// WaitForInstanceRunning inspects the instance once and returns its internal and
// external IPs when it is RUNNING. ("", "", nil) means "not running yet,
// requeue". Like the AWS version, states that are never followed by RUNNING
// again (the controller never starts an instance) are an error so the
// NodeProvision fails instead of polling forever: STOPPING, STOPPED,
// TERMINATED (a Spot preemption or a crashed boot), SUSPENDING, SUSPENDED,
// DEPROVISIONING, and an instance that disappeared. API errors keep their
// class (see IsTransient) so the caller may retry a throttled call.
func WaitForInstanceRunning(
	ctx context.Context,
	np *mlv1alpha1.NodeProvision,
	creds Credentials,
	instanceName string,
) (internalIP, externalIP string, err error) {
	name := np.Name
	zone, project := zoneOf(np), projectOf(np, creds)
	if zone == "" || project == "" {
		return "", "", fmt.Errorf("spec.gcpConfig.zone/projectId are not resolved")
	}
	c, err := newClient(ctx, creds)
	if err != nil {
		return "", "", fmt.Errorf("creating GCE client: %w", err)
	}
	defer c.Close() //nolint:errcheck

	log.Printf("[INFO] NodeProvision/%s: Waiting for instance readiness", name)
	inst, err := c.GetInstance(ctx, project, zone, instanceName)
	if err != nil {
		if IsNotFound(err) {
			return "", "", fmt.Errorf("instance %s not found (deleted or preempted)", instanceName)
		}
		return "", "", fmt.Errorf("describing instance %s: %w", instanceName, err)
	}
	switch status := inst.GetStatus(); status {
	case "RUNNING":
		// read the addresses below
	case "STOPPING", "STOPPED", "TERMINATED", "SUSPENDING", "SUSPENDED", "DEPROVISIONING":
		return "", "", fmt.Errorf("instance %s entered terminal state %q and will never become running", instanceName, status)
	default:
		// PROVISIONING, STAGING, REPAIRING, or not reported yet: keep polling.
		return "", "", nil
	}

	private, public := instanceIPs(inst)
	if private == "" {
		return "", "", nil // running but the NIC is not populated yet
	}
	log.Printf("[INFO] NodeProvision/%s: Assigned internal IP %s", name, private)
	if public != "" {
		log.Printf("[INFO] NodeProvision/%s: Assigned external IP %s", name, public)
	}
	return private, public, nil
}

// instanceIPs returns the internal IP and external (NAT) IP of the primary NIC.
func instanceIPs(inst *computepb.Instance) (internal, external string) {
	if len(inst.GetNetworkInterfaces()) == 0 {
		return "", ""
	}
	nic := inst.GetNetworkInterfaces()[0]
	internal = nic.GetNetworkIP()
	for _, ac := range nic.GetAccessConfigs() {
		if ip := ac.GetNatIP(); ip != "" {
			external = ip
			break
		}
	}
	return internal, external
}

// DeleteInstance deprovisions a node: it deletes the instance (waiting for the
// operation) and the per-node firewall rules this controller created. It is
// idempotent — an instance or rule that is already gone is success — and
// instanceName may be empty when no instance was ever recorded (only the
// firewall rules are then removed). An instance that exists under that name but
// carries a different UID label is never deleted.
//
// The node's SSH key lives in the instance's metadata and disappears with it.
func DeleteInstance(ctx context.Context, np *mlv1alpha1.NodeProvision, creds Credentials, instanceName string) error {
	name := np.Name
	cfg := np.Spec.GCPConfig
	project, zone := projectOf(np, creds), zoneOf(np)
	if cfg == nil || zone == "" || project == "" {
		// The launch path never got past defaults resolution: nothing exists.
		log.Printf("[INFO] NodeProvision/%s: no resolved GCP location — nothing to delete", name)
		return nil
	}
	c, err := newClient(ctx, creds)
	if err != nil {
		return fmt.Errorf("creating GCE client: %w", err)
	}
	defer c.Close() //nolint:errcheck

	if instanceName != "" {
		log.Printf("[INFO] NodeProvision/%s: Deleting GCE instance %s", name, instanceName)
		// With zoneFallback and no recorded zone the instance may be in any zone of
		// the region (a delete that follows a crash before the zone was persisted).
		zones, zerr := instanceSearchZones(ctx, c, project, np)
		if zerr != nil {
			return zerr
		}
		for _, zone := range zones {
			inst, owned, lerr := lookupInstance(ctx, c, project, zone, instanceName, string(np.UID))
			switch {
			case lerr != nil:
				return fmt.Errorf("looking up instance %s: %w", instanceName, lerr)
			case inst == nil:
				log.Printf("[INFO] NodeProvision/%s: Instance %s already gone (zone %s)", name, instanceName, zone)
			case !owned:
				log.Printf("[WARN] NodeProvision/%s: instance %s carries a different NodeProvision UID label; NOT deleting it", name, instanceName)
			default:
				if derr := c.DeleteInstance(ctx, project, zone, instanceName); derr != nil && !IsNotFound(derr) {
					return fmt.Errorf("deleting instance %s: %w", instanceName, derr)
				}
				log.Printf("[INFO] NodeProvision/%s: Instance %s deleted", name, instanceName)
			}
		}
	}

	netProject, _ := ParseNetworkRef(project, cfg.Network)
	return deleteFirewalls(ctx, c, netProject, InstanceName(np))
}

// parsePort converts a string port value to int, returning def when empty or
// unparseable (VPN ports are stored as strings in the NetConfig).
func parsePort(s string, def int) int {
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil || n <= 0 || n > 65535 {
		return def
	}
	return n
}

// defaultMgmtSources returns the default source ranges of the no-VPN per-node
// rule: the RFC1918 ranges plus the node's own subnetwork range when it is not
// already inside one of them. The lookup is best effort: if the subnetwork cannot
// be read the RFC1918 default is used.
func defaultMgmtSources(ctx context.Context, c computeAPI, project string, cfg *mlv1alpha1.GCPConfig) []string {
	out := append([]string(nil), PrivateRanges...)
	region, ok := RegionOfZone(cfg.Zone)
	if !ok {
		return out
	}
	netProject, netName := ParseNetworkRef(project, cfg.Network)
	// An auto-mode network's subnetwork in a region is named like the network.
	subProject, subRegion, subName := netProject, region, netName
	if cfg.Subnetwork != "" {
		p, r, n, err := ParseSubnetworkRef(netProject, region, cfg.Subnetwork)
		if err != nil {
			return out
		}
		subProject, subRegion, subName = p, r, n
	}
	sn, err := c.GetSubnetwork(ctx, subProject, subRegion, subName)
	if err != nil {
		log.Printf("[WARN] firewall: cannot read subnetwork %s/%s to widen the default source ranges (using RFC1918 only): %s",
			subRegion, subName, Describe(err))
		return out
	}
	_, subnet, err := net.ParseCIDR(sn.GetIpCidrRange())
	if err != nil {
		return out
	}
	for _, r := range PrivateRanges {
		if _, priv, perr := net.ParseCIDR(r); perr == nil && priv.Contains(subnet.IP) {
			if ones, _ := subnet.Mask.Size(); ones >= maskLen(priv) {
				return out // already covered: keep the standard rule unchanged
			}
		}
	}
	return append(out, subnet.String())
}

func maskLen(n *net.IPNet) int { o, _ := n.Mask.Size(); return o }

// schedulingFor is the instance's scheduling block. Spot VMs cannot auto-restart
// and are deleted when preempted, so a preempted node vanishes instead of
// lingering stopped (and billed for its disk). Machines with GPUs (built in or
// attached) and series that cannot live-migrate use TERMINATE; the others
// MIGRATE. A series missing from the table gets no block (Google's default).
func schedulingFor(machineType string, cfg *mlv1alpha1.GCPConfig) *computepb.Scheduling {
	if cfg.Spot {
		return &computepb.Scheduling{
			ProvisioningModel:         proto.String("SPOT"),
			InstanceTerminationAction: proto.String("DELETE"),
			AutomaticRestart:          proto.Bool(false),
			OnHostMaintenance:         proto.String(hostMaintenanceTerm),
		}
	}
	s, known := lookupSeries(machineType)
	switch {
	case s.SchedulingUnset && !UsesGPU(machineType, cfg):
		return nil
	case UsesGPU(machineType, cfg) || (known && !s.LiveMigrate):
		return &computepb.Scheduling{
			OnHostMaintenance: proto.String(hostMaintenanceTerm),
			AutomaticRestart:  proto.Bool(true),
		}
	case known:
		return &computepb.Scheduling{
			OnHostMaintenance: proto.String(hostMaintenanceMigrate),
			AutomaticRestart:  proto.Bool(true),
		}
	}
	return nil
}

// uniqueZones drops duplicates, keeping first-seen order.
func uniqueZones(zs []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(zs))
	for _, z := range zs {
		if !seen[z] {
			seen[z] = true
			out = append(out, z)
		}
	}
	return out
}
