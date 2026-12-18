/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// RemoteClusterSpec defines the desired state of RemoteCluster
type RemoteClusterSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	// The following markers will use OpenAPI v3 schema to validate the value
	// More info: https://book.kubebuilder.io/reference/markers/crd-validation.html

	// foo is an example field of RemoteCluster. Edit remotecluster_types.go to remove/update
	// +optional
	ClusterName string `json:"clusterName"` // this has to be unique for each cluster, and will be used as the cluster name when provisioning, and also will be used as the parent cluster
	Host        string `json:"host"`
	// UserFacingIP is the IPv4 address exposed to users by an external HTTPS
	// reverse proxy. It does not change the node address used for provisioning.
	// +optional
	// +kubebuilder:validation:Format=ipv4
	UserFacingIP string `json:"userFacingIP,omitempty"`
	// LocalPrimaryIP string    `json:"localPrimaryIP,omitempty"` // the primary IP of the local node that is used to connect to the remote cluster, this is used for VPN connection
	VPNConfig VPNConfig `json:"vpnConfig,omitempty"`
	Port      string    `json:"port"`
	User      string    `json:"user"`
	NodeInfo  NodeInfo  `json:"nodeInfo,omitempty"`

	Auth RemoteClusterAuth `json:"auth"`

	// SSHJumpHost is a bastion the controller tunnels its SSH connections
	// through when spec.host is not directly reachable, like OpenSSH's
	// ProxyJump: the controller logs in to the jump host and asks it to open
	// a TCP connection to spec.host:spec.port, over which it then logs in to
	// the node as spec.user with spec.auth. spec.host and spec.port are
	// therefore the node's address as the JUMP HOST sees it.
	//
	// It is used whenever the controller dials spec.host: always with
	// spec.disableVPN, and with the VPN while spec.vpnConfig.ip is empty.
	// When spec.vpnConfig.ip is set (VPN mode) the controller reaches the node
	// over WireGuard directly and the jump host is not used.
	//
	// The node's host key is verified (when SSH_KNOWN_HOSTS_FILE is set)
	// under spec.host as written, the jump host's under [host]:port, as
	// OpenSSH does.
	// +optional
	SSHJumpHost *SSHJumpHost `json:"sshJumpHost,omitempty"`
	GitConfig   GitConfig    `json:"gitConfig,omitempty"`

	// DisableVPN runs the cluster without WireGuard. Use it when spec.host is
	// an IP that is directly reachable by the controller and by the other
	// nodes of the cluster. spec.host must be an IP address bound to a local
	// interface on the node; it is used as the kubelet node IP (and, for a
	// control-plane, the API server advertise address) in place of the wg0
	// address.
	//
	// The mode belongs to the whole cluster and is decided by the
	// control-plane: it publishes it in the cluster's NodeProvisionNetConfig,
	// workers (RemoteCluster and NodeProvision) inherit it, and a node that
	// disables the VPN under a VPN control-plane is failed. With it set, no VPN
	// server is contacted, no VPN range/credentials are published or copied, no
	// peer is removed, Cilium is not pinned to wg0, WireGuard is not installed
	// or torn down, and spec.vpnConfig is ignored.
	// +optional
	DisableVPN bool `json:"disableVPN,omitempty"`

	// Safety controls how invasive provisioning is on a host that already runs
	// other workloads (a shared GPU server with Docker containers, a host with
	// its own firewall, ...). Omit it (or use mode Standard) for the historical
	// behaviour; use mode PreserveExisting to provision without disturbing the
	// existing environment. See docs/controllers-user-guide.md.
	// +optional
	Safety *SafetyConfig `json:"safety,omitempty"`
}

// SafetyConfig configures the PreserveExisting provisioning mode.
//
// In PreserveExisting mode the operator runs a read-only preflight and refuses
// to start when the host would be disturbed; it never runs the destructive
// steps of the standard flow (kubeadm reset of an existing cluster, killall of
// runtimes, apt upgrades or removals, time-sync, swap, driver, toolkit or CDI
// changes, package purges); it keeps a node-side ledger of everything it
// creates and proves after every phase that the protected state (Docker,
// containerd and NVIDIA services and their configuration files) did not
// change; and on delete it removes only what the ledger lists. It requires
// spec.disableVPN=true.
type SafetyConfig struct {
	// Mode is Standard (default: the historical behaviour) or PreserveExisting.
	// +kubebuilder:validation:Enum=Standard;PreserveExisting
	// +kubebuilder:default=Standard
	// +optional
	Mode string `json:"mode,omitempty"`

	// GPUAllowList lists the UUIDs (nvidia-smi -L) of the GPUs the platform may
	// use. Required on a GPU node in PreserveExisting mode. The node is not
	// labelled gpu=on and no GPU is exposed by the operator: the list is
	// recorded as the node annotation infra.dcn.ssu.ac.kr/gpu-allowlist and the
	// GPU device plugin must be restricted to it before anyone labels the node.
	// Every listed GPU must be idle when provisioning starts.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^GPU-[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`
	GPUAllowList []string `json:"gpuAllowList,omitempty"`

	// ProtectedServices are systemd units that must not be restarted, added to
	// the defaults (docker, containerd, nvidia-fabricmanager, nvidia-dcgm,
	// nvidia-persistenced, ssh).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^[A-Za-z0-9@._:-]{1,100}\.(service|socket|timer|mount|path)$`
	ProtectedServices []string `json:"protectedServices,omitempty"`

	// ProtectedFiles are absolute paths or globs whose content must not change,
	// added to the defaults (Docker and containerd configuration, the NVIDIA
	// toolkit, CDI specs, ufw rule files, sshd_config).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^/[A-Za-z0-9._@:+*?/-]{1,200}$`
	ProtectedFiles []string `json:"protectedFiles,omitempty"`

	// AcknowledgedFindings lists preflight finding codes a human accepts. Only
	// disk-low, gpu-allowlist-busy, existing-config-files and kubectl-shadowed can
	// be acknowledged; every other blocking finding can never be overridden.
	// +optional
	AcknowledgedFindings []string `json:"acknowledgedFindings,omitempty"`

	// SkipPackageVariants lists extra PackageVariant names that are not created
	// for this cluster. In PreserveExisting mode gpu-operator-variant is created
	// with the driver, container toolkit, device plugin, MIG manager and DCGM
	// forced off, so the host's own driver and NVIDIA runtimes stay in charge.
	// +optional
	SkipPackageVariants []string `json:"skipPackageVariants,omitempty"`

	// RuntimeExcludePaths lists files of the cnlab-runtime package that must NOT be installed
	// because the host already has them. /usr/bin/runc cannot be excluded: the runtime's runc is always
	// installed privately at /opt/cnlab/bin/runc (CRI-O uses it) and a host runc is never touched. CRI-O
	// and CRIU are the runtime's own whatever the host has: existing CRI-O, containers, CNI and CRIU
	// configuration and runtimes are backed up first under /var/lib/cnlab-provisioner/backup.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:Pattern=`^/[A-Za-z0-9._@:+/-]{1,200}$`
	RuntimeExcludePaths []string `json:"runtimeExcludePaths,omitempty"`

	// Firewall optionally lets the operator add (never remove) the ufw rules a
	// default-deny host needs. Without it the preflight only reports them.
	// +optional
	Firewall *SafetyFirewall `json:"firewall,omitempty"`
}

// SafetyFirewall configures the ufw rules the operator may add.
type SafetyFirewall struct {
	// Manage adds the rules below when ufw is active. Each rule is tagged with
	// the comment cnlab-provisioner; deleting the RemoteCluster removes exactly
	// those. Opt-in because the interplay of ufw and the CNI must be rehearsed.
	// +optional
	Manage bool `json:"manage,omitempty"`

	// PodToHostPorts are the host TCP ports pods may reach (default 6443, 10250).
	// +optional
	// +kubebuilder:validation:MaxItems=32
	PodToHostPorts []int32 `json:"podToHostPorts,omitempty"`

	// APIServerCIDRs may reach the API server on TCP 6443.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	APIServerCIDRs []string `json:"apiServerCIDRs,omitempty"`
}

// SSHJumpHost describes an SSH bastion (jump host) in front of a node.
type SSHJumpHost struct {
	// Host is the jump host's address (IP or DNS name) as reachable from the
	// controller.
	// +kubebuilder:validation:MinLength=1
	Host string `json:"host"`

	// Port is the jump host's SSH port. Defaults to "22".
	// +optional
	Port string `json:"port,omitempty"`

	// User is the login name on the jump host. Defaults to spec.user.
	// +optional
	User string `json:"user,omitempty"`

	// Auth holds the jump host's credential, exactly like spec.auth (one of
	// sshPrivateKeySecretRef or passwordSecretRef; a value starting with
	// "-----BEGIN" is a private key, anything else a password). The Secret
	// is read from the RemoteCluster's namespace. Defaults to spec.auth.
	// +optional
	Auth *RemoteClusterAuth `json:"auth,omitempty"`
}

type VPNConfig struct {
	IP                   string               `json:"ip,omitempty"`
	VPNServerPublicIP    string               `json:"vpnServerPublicIP,omitempty"`
	VPNServerSSHPort     string               `json:"vpnServerSSHPort,omitempty"`
	VPNServerSSHUsername string               `json:"vpnServerSSHUsername,omitempty"`
	VPNSSHCredentialsRef VPNSSHCredentialsRef `json:"vpnSshCredentialsRef,omitempty"`
}

type VPNSSHCredentialsRef struct {
	Name      string `json:"name,omitempty"`
	NameSpace string `json:"namespace,omitempty"`
	Key       string `json:"key,omitempty"`
}

type NodeInfo struct {
	NodeType       string         `json:"nodeType"`     // control-plane or worker
	HardwareType   string         `json:"hardwareType"` // cpu or gpu
	SoftwareConfig SoftwareConfig `json:"softwareConfig,omitempty"`
}

// ImagePrepull describes a single image to pre-pull and which node types should pull it.
type ImagePrepull struct {
	// Image is the fully-qualified container image reference.
	Image string `json:"image"`
	// NodeTarget controls which worker nodes pull this image.
	// "gpu"  — GPU workers only.
	// "all"  — every worker node (CPU and GPU).
	// +kubebuilder:validation:Enum=gpu;all
	// +kubebuilder:default=all
	NodeTarget string `json:"nodeTarget,omitempty"`
}

// PlatformVariable is a single key/value pair injected into each PackageVariant's
// spec.packageContext.data, overriding the package's committed defaults.
type PlatformVariable struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type SoftwareConfig struct {
	// NvidiaDriverVersion           string   `json:"nvidiaDriverVersion,omitempty"`
	// NvidiaContainerToolkitVersion string   `json:"nvidiaContainerToolkitVersion,omitempty"`
	// K8sDevicePluginVersion        string   `json:"k8sDevicePluginVersion,omitempty"`
	SchedulerType     string         `json:"schedulerType,omitempty"`     // e.g., "kube-scheduler" or "volcano" | if volcano is used packagevariant for volcano and volcano-vgpu-device-plugin will be installed otherwise hami packagevariant for kube-scheduler
	KubernetesVersion string         `json:"kubernetesVersion,omitempty"` // e.g., "v1.34.2"
	ImagePrepulls     []ImagePrepull `json:"imagePrepulls,omitempty"`

	// InsecureRegistries lists container registries (host or host:port, e.g.
	// "harbor.example.com:30002") that CRI-O must reach over plain HTTP or with
	// an untrusted/self-signed certificate. Each is written to a
	// /etc/containers/registries.conf.d drop-in with insecure = true on every
	// node provisioned by this operator (on-prem, AWS, GCP) BEFORE CRI-O starts.
	// Use it for registries that are not listed in imagePrepulls but are pulled
	// from by other workloads.
	//
	// Backward compatibility: the registry host of every fully-qualified image
	// in imagePrepulls is ALSO marked insecure, exactly as before; the effective
	// list is the de-duplicated, sorted union of both. Entries must be a bare
	// host or host:port: no scheme, path, spaces, quotes or other special
	// characters (invalid entries are rejected).
	//
	// CRI-O reads registries.conf.d only at start, so nodes that are already
	// provisioned need a one-time manual CRI-O restart after the drop-in is
	// written (see docs/controllers-user-guide.md).
	// +optional
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=259
	// +kubebuilder:validation:items:Pattern=`^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:[0-9]{1,5})?$`
	InsecureRegistries []string `json:"insecureRegistries,omitempty"`

	// ImagePullSecretRef optionally references a Secret containing registry
	// credentials used when pre-pulling private images listed in ImagePrepulls.
	// The Secret must have "username" and "password" keys.
	// +optional
	ImagePullSecretRef *SecretKeyReference `json:"imagePullSecretRef,omitempty"`

	// CnlabRuntime configures the prebuilt cnlab-runtime OCI artifact installation.
	// All fields are optional; defaults apply when omitted.
	// +optional
	CnlabRuntime *CnlabRuntimeConfig `json:"cnlabRuntime,omitempty"`

	// PlatformVariables holds cluster-specific key/value pairs injected into
	// every PackageVariant's spec.packageContext.data.  Each key overrides the
	// corresponding default in the package's committed package-context.yaml.
	// +optional
	PlatformVariables []PlatformVariable `json:"platformVariables,omitempty"`
}

// CnlabRuntimeConfig defines how to obtain the prebuilt cnlab-runtime OCI artifact.
type CnlabRuntimeConfig struct {
	// Registry is the OCI registry host. Default: "ghcr.io"
	// +optional
	Registry string `json:"registry,omitempty"`
	// Repository is the image repository path. Default: "vitu-mafeni/cnlab-runtime"
	// +optional
	Repository string `json:"repository,omitempty"`
	// Version is the artifact version tag. Default: "1.0.0-beta"
	// +optional
	Version string `json:"version,omitempty"`
	// OrasVersion is the ORAS CLI version to install. Default: "1.3.2"
	// +optional
	OrasVersion string `json:"orasVersion,omitempty"`
	// OSVariant selects how the artifact tag is chosen. Empty (default): Version
	// is used exactly as given. "auto": Version is the base version (e.g.
	// "1.0.2") and each node picks its own build from /etc/os-release, installing
	// "<Version>-ubuntu20" on Ubuntu 20.x/21.x and "<Version>-ubuntu22" on
	// Ubuntu 22.x-25.x and "<Version>-ubuntu26" on Ubuntu 26.x and newer. Use it
	// for clusters that mix supported OS releases; it requires an explicit
	// Version without an OS suffix.
	// +kubebuilder:validation:Enum=auto
	// +optional
	OSVariant string `json:"osVariant,omitempty"`
	// CredentialsRef references a Secret with "username" and "token" keys
	// for authenticating to the OCI registry. Follows the same pattern as
	// VPNSSHCredentialsRef — set Name to enable secret lookup.
	// +optional
	CredentialsRef VPNSSHCredentialsRef `json:"credentialsRef,omitempty"`
}

type GitConfig struct {
	Enable      string `json:"enable,omitempty"` // "true" or "false"
	GitServer   string `json:"gitServer"`        // e.g., "https://github.com"
	GitUsername string `json:"gitUsername"`      // e.g., "nephio"
	// UpstreamPlatformRepo is the name of the git repository in the management cluster that serves as the source of truth for platform configuration.
	UpstreamPlatformRepo string `json:"upstreamPlatformRepo"` // e.g., "catalog-workloads-mlplatform"
	PackageRevision      string `json:"packageRevision"`      // e.g., branch/tag/commit like "main" or "v1.0.0"
}

type RemoteClusterAuth struct {
	// PasswordSecretRef holds the secret reference for password-based SSH authentication.
	// +optional
	PasswordSecretRef *SecretKeyReference `json:"passwordSecretRef,omitempty"`

	// SSHPrivateKeySecretRef holds the secret reference for private-key based SSH authentication.
	// The secret value should be the raw private key data.
	// +optional
	SSHPrivateKeySecretRef *SecretKeyReference `json:"sshPrivateKeySecretRef,omitempty"`
}

type SecretKeyReference struct {
	Name string `json:"name"`
	// +optional
	Key string `json:"key,omitempty"`
}

// RemoteClusterStatus defines the observed state of RemoteCluster.
type RemoteClusterStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions is an ordered list of provisioning progress entries.
	// Each entry records one step (success or failure) as it happens, building
	// a full audit trail rather than overwriting prior state.
	// +optional
	Conditions  []metav1.Condition `json:"conditions,omitempty"`
	Phase       string             `json:"phase,omitempty"`
	Message     string             `json:"message,omitempty"`
	JoinCommand string             `json:"joinCommand,omitempty"`

	// CnlabSyncRetryCount is the number of consecutive failures pushing
	// cnlab-runtime credentials to the remote cluster.  When it reaches
	// maxCnlabSyncRetries the controller stops retrying and surfaces an error
	// condition; the VPN link to the remote cluster may be down.
	// +optional
	CnlabSyncRetryCount int `json:"cnlabSyncRetryCount,omitempty"`

	// ProvisionRetryCount is the number of consecutive provisioning failures.
	// When it reaches maxProvisionRetries the controller stops retrying and
	// leaves the resource in Failed phase; manual intervention is required.
	// +optional
	ProvisionRetryCount int `json:"provisionRetryCount,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// RemoteCluster is the Schema for the remoteclusters API
type RemoteCluster struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty,omitzero"`

	// spec defines the desired state of RemoteCluster
	// +required
	Spec RemoteClusterSpec `json:"spec"`

	// status defines the observed state of RemoteCluster
	// +optional
	Status RemoteClusterStatus `json:"status,omitempty,omitzero"`
}

// +kubebuilder:object:root=true

// RemoteClusterList contains a list of RemoteCluster
type RemoteClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RemoteCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&RemoteCluster{}, &RemoteClusterList{})
}
