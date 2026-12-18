# remote-cluster-provisioner — Controllers User Guide

> **Repository:** [Github](https://github.com/vitu-mafeni/remote-cluster-provisioner/tree/harbor)

## Table of contents

1. [Overview](#1-overview)
2. [Architecture & Diagrams](#2-architecture--diagrams)
3. [Prerequisites](#3-prerequisites)
4. [Installation](#4-installation)
5. [Usage](#5-usage)
6. [Examples](#6-examples)
7. [Logs & Troubleshooting](#7-logs--troubleshooting)
8. [Controller Lifecycle / Reconciliation](#8-controller-lifecycle--reconciliation)
9. [Operations](#9-operations)
10. [Reference](#10-reference)

---

## 1. Overview

### 1.1 What the controllers are

`remote-cluster-provisioner` runs as a single controller Deployment that manages three kinds of
resources (CRDs), across two areas of responsibility:

| Resource (Kind) | Where you create it | What it's for |
|---|---|---|
| `RemoteCluster` | **Management cluster** | Bootstraps a brand-new remote cluster (control plane + workers) from bare hosts |
| `NodeProvision` | **Remote (workload) cluster** | Adds worker nodes to a cluster that already exists |
| `NodeProvisionNetConfig` | **Remote (workload) cluster** | Shared cluster-wide configuration (VPN, join command, registry credentials) that `NodeProvision` reads from |

The same controller image runs on both the management cluster and every remote cluster it
creates — which behavior you get is simply a matter of which of these resources you create on
which cluster.

`NodeProvisionNetConfig` is **not** something you interact with much directly: it's created and
kept up to date automatically, and its only job is to hold shared settings (VPN range, join
command, registry credentials) that `NodeProvision` reads when adding a node. You mainly touch it
when you want to change a cluster-wide setting (e.g. rotate registry credentials) without editing
every node individually.

### 1.2 What each controller does

**Cluster bootstrap (`RemoteCluster`, applied on the management cluster)** — given SSH access to a
bare Ubuntu 22.04 host and a `RemoteCluster` resource, it turns that host into either:
- a fully working Kubernetes **control-plane** node (Kubernetes itself, container runtime,
  networking, and a GitOps platform stack), or
- a **worker** node joined to a control-plane you already created in the same logical cluster.

Once a cluster is up, it also keeps that cluster's shared configuration in sync (VPN settings,
software versions, registry credentials), rotates its join token automatically, and cleanly tears
a node back down (removes it from Kubernetes, from the VPN, and resets it) when you delete the
`RemoteCluster` resource.

**Cluster scale-out (`NodeProvision`, applied on the remote/workload cluster itself)** — given a
`NodeProvision` resource, it adds **one more worker node** to a cluster that a `RemoteCluster` has
already bootstrapped, using either:
- **`OnPrem`** — an existing bare-metal/VM host you already have, reached over SSH, or
- **`AWS`** — a brand-new EC2 instance it launches for you (it can pick a sensible instance type,
  AMI, and network config automatically if you don't specify one).

This one keeps working even if the management cluster becomes unreachable — it can add nodes to
its own cluster independently.

### 1.3 How they interact with each other

```
Management cluster                          Remote (workload) cluster
┌───────────────────────┐                    ┌──────────────────────────┐
│ Cluster bootstrap      │── SSH: install ──▶│ Control-plane / worker    │
│ (RemoteCluster)         │   Kubernetes,      │ nodes                    │
└──────────┬──────────────┘   VPN, platform    └──────────┬───────────────┘
           │ writes shared config over SSH                │
           ▼                                               ▼
   NodeProvisionNetConfig  ◀────────────────────  Cluster scale-out
   (join command, VPN,                            (NodeProvision)
    registry credentials)                          reads shared config
```

Cluster bootstrap is the only one of the two that talks to your GitOps platform (Nephio/Porch) and
the only one that does the very first Kubernetes install on a control-plane node. Cluster scale-out
never does that first install — it only ever adds a node to a cluster whose join information is
already available.

### 1.4 When to use which

| You want to... | Use this, applied here |
|---|---|
| Stand up a brand-new cluster from bare hosts | `RemoteCluster`, `nodeInfo.nodeType: control-plane`, on the **management cluster** |
| Add a worker while you're still building out a new cluster | `RemoteCluster`, `nodeInfo.nodeType: worker`, on the **management cluster** |
| Add on-prem/bare-metal capacity to a cluster that's already running | `NodeProvision`, `provider: OnPrem`, on the **remote cluster** |
| Burst into the cloud with extra capacity | `NodeProvision`, `provider: AWS`, on the **remote cluster** |
| Rotate registry credentials, change the VPN range, or bump the Kubernetes version for future nodes | Edit `NodeProvisionNetConfig` (or the parent `RemoteCluster`, which keeps it in sync) |

---

## 2. Architecture & Diagrams

### 2.1 Overall architecture

<figure>
<img src="diagrams/architecture.svg" alt="Overall architecture: the management cluster's bootstrap controller installs control-plane and worker nodes over SSH and writes shared config to the remote cluster; the remote cluster's scale-out controller reads that config to add more nodes and refreshes tokens against its own Kubernetes API; both controllers register VPN peers on the WireGuard server.">
<figcaption>Both controllers install/join nodes over SSH, keep the remote cluster's shared config in sync, and manage VPN peers; only the bootstrap controller talks to the GitOps platform.</figcaption>
</figure>

Numbered flow:

1. Cluster bootstrap connects over SSH to install Kubernetes, the container runtime, networking
   (over the WireGuard VPN), and — for control planes — a GitOps agent plus platform baseline.
2. On success, it writes the cluster's shared configuration (join command, VPN range, software
   versions, and — if configured — registry credentials) to that cluster's own
   `NodeProvisionNetConfig`.
3. Cluster scale-out, running on the remote cluster, reads that shared configuration whenever it
   needs a join command, VPN server details, or registry credentials for a **new** node.
4. Back on the management cluster, cluster bootstrap deploys your GitOps platform stack onto the
   new cluster (only if you opted into that).
5. Cluster scale-out provisions the new node — over SSH for on-prem hosts, or by launching an EC2
   instance for AWS — and joins it using the cached join command.
6. Once joined, cluster scale-out refreshes the cluster's own join token directly against its own
   Kubernetes API (no dependency on the management cluster) and labels the new node so
   GPU/CPU-specific workloads schedule onto it correctly.

Both controllers register and remove WireGuard peers on the VPN server automatically as nodes are
added and removed.

### 2.2 `RemoteCluster`: what happens, phase by phase

<figure>
<img src="diagrams/remotecluster-phases.svg" alt="RemoteCluster phase flow: a new resource starts Provisioning, moves to Ready on success or Failed on error; Failed retries up to 5 times before requiring manual attention; a Ready cluster receives routine upkeep and is cleaned up on deletion.">
<figcaption>RemoteCluster moves Provisioning → Ready, retries up to 5 times on failure, and is cleaned up on deletion.</figcaption>
</figure>

### 2.3 `NodeProvision`: what happens, phase by phase

<figure>
<img src="diagrams/nodeprovision-phases.svg" alt="NodeProvision phase flow: a new resource is validated, then provisioned over SSH (on-prem) or via EC2 and cloud-init (AWS), joins the cluster, optionally pre-pulls images on GPU nodes, then becomes Ready; failures retry up to 5 times before requiring manual attention.">
<figcaption>NodeProvision validates, provisions via SSH or EC2, joins the cluster, optionally pre-pulls GPU images, then becomes Ready.</figcaption>
</figure>

`status.phase` takes the values listed in [§10.2](#102-nodeprovision) (`Pending`, `Validating`,
`Provisioning`, `CreatingInstance`, `WaitingForInstance`, `ConfiguringVPN`, `Bootstrapping`,
`Joining`, `RegisteringNode`, `VerifyingHealth`, `PrePullingImages`, `Ready`, `Failed`,
`Deleting`); which ones you see depends on the provider. `ConfiguringVPN` is skipped when the VPN
is disabled (`disableVPN: true`).

---

## 3. Prerequisites

### 3.1 Cluster software and versions

- **A running management-cluster Kubernetes API** to install the CRDs and the controller into.
- **Target Kubernetes version for the clusters you're building** — set per cluster via
  `kubernetesVersion` (e.g. `v1.34.2`) in your `RemoteCluster`/`NodeProvisionNetConfig` — this is
  entirely independent of whatever Kubernetes version your management cluster runs.
- **Nephio/Porch**, on the management cluster, **only if** you turn on `gitConfig.enable: "true"`
  to have the platform stack deployed via GitOps.

### 3.2 Environment/configuration

- **SSH reachability** — the controller must be able to reach every host you list (by LAN IP or
  its VPN IP) on the SSH port you configure (default `22`). There's no bastion/jump-host support;
  it connects directly.
- **Passwordless `sudo`** for the SSH user on every host you provision.
- **Ubuntu 22.04 (Jammy)** on every host that becomes a cluster node.
- **A WireGuard VPN server** reachable over SSH — **required only when `disableVPN` is `false`**
  (the default); clusters created with `disableVPN: true` never contact a VPN server (see
  [§5.1](#51-remotecluster--createmanage-a-cluster-from-the-management-cluster)). See
  [WIREGUARD_SETUP.md](wireguard-setup-bundle/WIREGUARD_SETUP.md) if you need to stand one up.
  Without a VPN, the nodes must be directly reachable from the controller and from each other.
- **GPU nodes**: NVIDIA drivers must already be installed on the host beforehand — this project
  does not install GPU drivers for you.
- **AWS credentials**, if you'll provision nodes with `provider: AWS` — either an access key/secret
  in a Secret, or an IAM role attached to the controller's pod.

### 3.3 Permissions

The controller needs a `ClusterRole` covering the `RemoteCluster`, `NodeProvision`, and
`NodeProvisionNetConfig` resources (including their status), Kubernetes `Node` objects, `Secret`s
(for join-token management, including in `kube-system`), read access (`get`) to the single
`kube-public/cluster-info` `ConfigMap` through a namespaced `Role` in `kube-public` (no
cluster-wide `ConfigMap` access is granted), `Job`s (for GPU image pre-pulling), and — only if you
enable GitOps deployment — the Nephio/Porch resource types. All of this is already defined in the
manifests you'll apply in [§4](#4-installation); you don't need to hand-write any RBAC.

#### SSH host key verification

By default the controller does **not** verify SSH host keys (it logs one warning), so make sure
the network path to your nodes and VPN server (e.g. the VPN tunnel itself) is one you trust. To
turn verification on, set the environment variable **`SSH_KNOWN_HOSTS_FILE`** on the controller
container to the path of an OpenSSH `known_hosts` file (mount it from a ConfigMap or Secret; a
commented example is in `deploy/deployment.yaml`). This is opt-in — defaults are unchanged. When it is set:

- the controller **fails closed**: a host that is not listed in the file is rejected, so every
  node, on-prem host and VPN server must be **pre-seeded** in the file *before* the resource that
  uses it is created (`ssh-keyscan -t ed25519,ecdsa,rsa <host>`; for a new AWS instance the host
  key is not known in advance, so verification will reject it unless you have a way to
  pre-seed it);
- only the host key types present in the file for a host are negotiated, so list the type the
  host actually offers;
- if the file cannot be read or parsed, **every** SSH connection fails (there is no silent fallback
  to "no verification");
- there is no trust-on-first-use cache: a reinstalled node presents a new host key and must be
  re-seeded.

---

## 4. Installation

> This guide assumes the controller container image is already built and pushed somewhere your
> cluster can pull it from. If you don't have that yet, ask whoever manages your image builds for
> the image reference before continuing.

### 4.1 Install the CRDs

```bash
make install
```

This applies the three CRDs to your management cluster:

- `RemoteCluster`
- `NodeProvision`
- `NodeProvisionNetConfig`

Verify:

```bash
kubectl get crds | grep -E 'dcn.ssu.ac.kr'
```

Expected output:

```
nodeprovisionnetconfigs.ml.dcn.ssu.ac.kr   2026-01-01T00:00:00Z
nodeprovisions.ml.dcn.ssu.ac.kr            2026-01-01T00:00:00Z
remoteclusters.infra.dcn.ssu.ac.kr         2026-01-01T00:00:00Z
```

### 4.2 Deploy the controller

```bash
make deploy IMG=<registry>/remote-cluster-provisioner:<tag>
```

Point `IMG` at the pre-built image you were given. This creates:

- Namespace **`remote-cluster-provisioner-system`**
- The controller's service account and permissions
- `Deployment/remote-cluster-provisioner-controller-manager` (1 replica)

> If you install from the static manifests in `deploy/` instead (`kubectl apply -k deploy/`, after
> setting the image as described in `deploy/kustomization.yaml`), the Deployment and service
> account are named `remote-cluster-provisioner` (no `-controller-manager` suffix) in the same
> namespace; substitute that name in the `deployment/...` commands used throughout this guide.
> RBAC there grants only `get` on `kube-public/cluster-info` for ConfigMaps (namespaced Role).

The same steps (§4.1 and §4.2) are what you'll also run **on every remote cluster** you create,
before you start applying `NodeProvision` resources there.

### 4.3 Apply your first resources

```bash
# On the management cluster — SSH credentials + a RemoteCluster
kubectl apply -f config/samples/infra_v1_remotecluster_gpu_worker.yaml

# On the remote cluster, once it exists — add a node via NodeProvision
kubectl apply -f config/samples/ml_v1alpha1_nodeprovision.yaml
```

(See [§6](#6-examples) for a full walk-through with expected output at each step.)

### 4.4 Verify the installation

```bash
# Controller pod is Running
kubectl get pods -n remote-cluster-provisioner-system

# Health/readiness endpoints (port-forward first)
kubectl port-forward -n remote-cluster-provisioner-system \
  deployment/remote-cluster-provisioner-controller-manager 8083:8083
curl -sf localhost:8083/healthz && echo OK
curl -sf localhost:8083/readyz  && echo OK

# CRDs are established
kubectl get crd remoteclusters.infra.dcn.ssu.ac.kr \
  -o jsonpath='{.status.conditions[?(@.type=="Established")].status}'
```

---

## 5. Usage

### 5.1 `RemoteCluster` — create/manage a cluster from the management cluster

Full field reference is in [§10.1](#101-remotecluster). Minimal control-plane example:

```yaml
apiVersion: infra.dcn.ssu.ac.kr/v1
kind: RemoteCluster
metadata:
  name: ml-cluster-cp
spec:
  clusterName: ml-cluster        # shared across every node in this logical cluster
  host: 192.168.3.234
  # Optional IP advertised by an external HTTPS reverse proxy:
  # userFacingIP: 203.0.113.10
  port: "22"
  user: ubuntu
  nodeInfo:
    nodeType: control-plane       # or: worker
    hardwareType: cpu             # or: gpu
    softwareConfig:
      kubernetesVersion: v1.34.2
      cnlabRuntime:
        registry: ghcr.io
        repository: vitu-mafeni/cnlab-runtime
        version: 1.0.0-beta
        orasVersion: 1.3.2
        credentialsRef:
          name: cnlab-runtime-registry
          namespace: default
  auth:
    sshPrivateKeySecretRef:
      name: cp-node-ssh-secret
      key: id_rsa
  vpnConfig:
    ip: 10.9.0.13
    vpnServerPublicIP: 13.215.206.108
    vpnServerSSHPort: "22"
    vpnServerSSHUsername: ubuntu
    vpnSshCredentialsRef:
      name: vpn-server-ssh-secret
      namespace: default
      key: id_rsa
  gitConfig:
    enable: "true"                # omit/false to skip GitOps platform deployment entirely
    gitServer: "http://192.168.3.99:31810"
    gitUsername: "nephio"
    upstreamPlatformRepo: "catalog-workloads-mlplatform"
    packageRevision: "v1.0.0"
```

Key fields to get right:

- **`nodeInfo.nodeType`** — `control-plane` installs a brand-new cluster on this host;
  `worker` joins this host to whichever `RemoteCluster` in the same namespace has a matching
  `spec.clusterName` and `nodeType: control-plane`. If that control-plane isn't `Ready` yet, the
  worker just waits and checks again periodically.
- **`auth`** — exactly one of `sshPrivateKeySecretRef` or `passwordSecretRef`. Key auto-detection:
  a secret value starting with `-----BEGIN` is treated as a private key; anything else as a
  password.
- **`vpnConfig.ip`** — once set, the controller talks to the node over its VPN IP instead of
  `spec.host`, which keeps working even after the node moves onto a different network path.
- **`userFacingIP`** (optional) — IPv4 address users enter to reach the platform over HTTPS.
  Set it on the control-plane `RemoteCluster`. When set, kubeadm installs and configures Nginx
  on the control-plane host, and the GitOps package receives it as `SITE_IP` (and `spec.host`
  as `NODE_IP`); browser-facing platform URLs use the HTTPS proxy origins.
  `platformVariables` can override the computed setter values. This does not change `spec.host`,
  SSH, kubelet/API-server addresses, or the NFS server address. Nginx proxies to the resolved
  control-plane node IP, which can differ from `userFacingIP`. HTTPS is fully automated (see
  **Platform TLS** below). An organization-issued certificate can be put at
  `/etc/nginx/tls/platform.crt` and `/etc/nginx/tls/platform.key` instead; it must include the
  configured IP as an IP SAN and is never replaced. Changing or clearing `userFacingIP` on a Ready
  cluster updates or removes the provisioner-managed proxy config. This host modification is not
  supported with `spec.safety.mode: PreserveExisting`.

  **Platform TLS** (control-plane host, `/etc/nginx/tls`; everything is derived from
  `userFacingIP`, nothing is set by hand):
  - **Publicly trusted certificate (public `userFacingIP`)** — the provisioner gets a
    [Let's Encrypt IP-address certificate](https://letsencrypt.org/2026/01/15/6day-and-ip-general-availability)
    (`shortlived` profile, about 6.7 days) with [lego](https://github.com/go-acme/lego) `v4.35.2`,
    downloaded once onto the host and checked against its published SHA-256. Browsers trust it with
    no import. Let's Encrypt checks `http://<userFacingIP>/.well-known/acme-challenge/` (port 80
    must be reachable from the internet); the provisioner accepts the Let's Encrypt terms on your
    behalf and registers no e-mail. A new certificate is requested when less than 3 days are left.
    A failed attempt is retried after 6 hours, after three failures once a day; meanwhile the
    platform-CA certificate below is served, so the site never goes without HTTPS.
    Private, CGNAT and documentation ranges are never tried. Annotate the control-plane
    `RemoteCluster` with `infra.dcn.ssu.ac.kr/public-tls: disabled` to use the platform CA only, or
    `staging` to test against Let's Encrypt staging (not trusted by browsers).
  - **Platform CA** — `platform-ca.crt` / `platform-ca.key` (0600), valid 10 years, created by the
    provisioner when none exists, limited by X.509 name constraints to `userFacingIP` (a leaked key
    could sign for nothing else). Always created: it signs the fallback certificate, and it is what
    pods and nodes trust (below). It is replaced only when `userFacingIP` changes or, about nine
    years in, when it would not outlive a new server certificate. For a **private** `userFacingIP`
    no public CA can issue a certificate, so browsers need this CA once: it is published at
    `http://<userFacingIP>/platform-ca.crt` for download (or push it with your device management).
  - **Fallback server certificate** — `platform.crt` / `platform.key`, signed by the platform CA,
    valid one year, renewed 30 days before expiry: new key, verified against the CA, previous pair
    kept as `.prev`, `nginx -t`, then reload (the previous pair is restored if Nginx rejects the
    new one). Clusters created before this existed (self-signed certificate) are moved over on the
    next reconcile.
  - **Unattended renewal** — `/usr/local/libexec/cnlab-platform-tls/renew.sh`, run by the systemd
    timer `cnlab-platform-tls.timer` every 6 hours and 2 minutes after every boot on the
    control-plane host, so certificates are renewed even while the controller is down. The timer
    is enabled and started as soon as it is installed, and the first pass runs immediately through
    `cnlab-platform-tls.service`. The controller rewrites the script and units when the settings
    change (restarting the timer so the change applies at once) and also runs a pass daily. `sudo systemctl start cnlab-platform-tls` runs
    one now; `journalctl -u cnlab-platform-tls` shows what it did.
  - **Operator certificates** — a pair you supplied is never replaced, and never by Let's Encrypt.
    If you also supply an issuing CA (`platform-issuing-ca.crt` / `.key`, signed by your own root in
    `platform-ca.crt`), your certificate is renewed with it (same names, chain served by Nginx);
    without one the pass only warns 30 days before expiry.
  - **`platform-ca` ConfigMap** — written in `ml-backend-system` and `kube-system` of the workload
    cluster (namespace created if missing): `ca.crt` is `platform-ca.crt` (or the host's normal
    trusted bundle when there is no platform CA), `ca-bundle.crt` is the normal bundle plus the
    platform CA, so in-cluster clients trust both the Let's Encrypt and the fallback certificate.
    Pods that mount it see a new CA within about a minute. A `platform-ca` ConfigMap you created
    yourself (without the `app.kubernetes.io/managed-by: remote-cluster-provisioner` label) is left alone.
  - **Node trust** — the DaemonSet `kube-system/platform-ca-node-trust` (every node, control-plane
    included, also nodes joined later by NodeProvision) keeps
    `/etc/containers/certs.d/<userFacingIP>:8444/cnlab-platform-ca.crt` equal to the platform CA,
    so CRI-O can pull images from the registry behind the HTTPS proxy (no restart needed). Other
    files there are left alone. It runs `busybox:1.36` as root with no capabilities and only the
    host's `/etc/containers/certs.d` mounted.
  - **Setters** — besides `SITE_IP`, the package receives `SITE_REGISTRY` (`<userFacingIP>:8444`).
    Packages must use it (image references, a `certs.d/<SITE_REGISTRY>` mount) instead of a
    hard-coded site address.
  - The annotation `infra.dcn.ssu.ac.kr/platform-tls` records the last successful pass (a failed
    pass is retried every 5 minutes), and `infra.dcn.ssu.ac.kr/nginx-config-version` the installed
    Nginx config, which is re-installed when the provisioner ships a newer one. Removing
    `userFacingIP` removes the provisioner's certificates, CA, timer and Let's Encrypt state
    (never an operator's files).
- **`disableVPN`** (default `false`) — run the **whole cluster** without WireGuard, when
  `spec.host` is a public (or otherwise directly routable) IP that is fully reachable by the
  controller and by the other nodes. Set it on the **control-plane**; it decides for the cluster:
  the control-plane publishes it in the cluster's `NodeProvisionNetConfig`, and every worker
  (`RemoteCluster` workers and `NodeProvision`s, on-prem and AWS) inherits it. A node that sets
  `disableVPN: true` under a VPN control-plane is failed with a clear message, because a mixed
  cluster cannot work. Inheritance flows control-plane `RemoteCluster` → `NodeProvisionNetConfig`
  → `NodeProvision`/worker (see [§7.5](#75-operational-notes) for the resulting conditions).
  - `spec.host` must be an **IP bound to a local interface on the node** (a NATed public IP fails
    early with a clear error); it becomes the kubelet node IP and, for the control-plane, the API
    server advertise address, in place of the `wg0` address.
  - Nothing VPN-related is touched: no VPN server contact, no VPN range/credentials published or
    copied, no peer allocation or removal, no WireGuard install or teardown, no AWS security
    group rule for UDP 51820. Instead of `--iface=wg0`, flannel is pinned **per node to the
    node's own address** (`--iface=$(FLANNEL_NODE_IP)`, taken from the pod's `status.hostIP`, which
    is the kubelet node IP), so the VXLAN endpoint is always the interface that carries the node
    IP, even on multi-homed hosts. `vpnConfig` is ignored.
  - Nodes must reach the address the control-plane advertises. Pod traffic (flannel VXLAN,
    UDP 8473) then crosses the network unencrypted.
  - Firewalling is yours to manage: the controller only opens what it needs itself (for AWS
    nodes the default security group it creates gets **SSH only**). The kubelet port
    (**TCP 10250**) and flannel VXLAN (**UDP 8473**) between the cluster's nodes must be allowed
    by your own security group / firewall (and TCP 6443 to the control-plane for joins).
  - Choose the mode when you create the cluster; switching an existing cluster is not supported.
- **`gitConfig.enable`** — a **string** `"true"`/`"false"`, not a bare `true`/`false`. Only when
  `"true"` does the platform stack get deployed via GitOps.

When `userFacingIP` is set, the provisioner-managed Nginx listeners and backend NodePorts are:

| Nginx listener | Route | Kubernetes NodePort |
|---|---|---:|
| 80 | Redirect to HTTPS on 443 | — |
| 443 | `/` portal | 30083 |
| 443 | `/api/` | 30082 |
| 443 | `/realms/`, `/resources/` | 30090 |
| 443 | `/hub/`, `/user/`, `/services/` | 30080 |
| 8443 | Advanced Monitoring | 30802 |
| 8444 | Harbor | 30728 |
| 8445 | Grafana | 32300 |
| 8446 | Prometheus | 30828 |
| 8447 | Alertmanager | 31901 |
| 8448 | HAMi UI | 31004 |
| 8450 | Keycloak administration | 30090 |

These are site-specific NodePort mappings; verify the deployed Services before using them.
Nginx listens on TCP 80, 443, 8443–8448, and 8450, while upstream connections use the
NodePorts above. Allow inbound access to those listener ports through the host and network
firewalls; the control-plane must also be able to reach its own NodePorts. Native workspace SSH
uses separately allocated TCP NodePorts; it does not pass through these HTTPS listeners.

On kubeadm-managed nodes, the provisioner adds tagged UFW rules when UFW is installed and
active. On the control plane with `userFacingIP`, it adds:

```sh
sudo ufw allow 80/tcp comment 'cnlab-provisioner'
sudo ufw allow 443/tcp comment 'cnlab-provisioner'
sudo ufw allow 8443:8448/tcp comment 'cnlab-provisioner'
sudo ufw allow 8450/tcp comment 'cnlab-provisioner'
```

On the control-plane and worker nodes it also adds
`sudo ufw allow 30000:32767/tcp comment 'cnlab-provisioner'` for native workspace SSH
NodePorts. This opens the full TCP NodePort range, not just SSH-specific services; restrict it
at your network firewall if other NodePorts must not be externally reachable. UFW is not enabled
or reconfigured by the provisioner. For `RemoteCluster` nodes in `PreserveExisting`, the
NodePort rule is added only when `spec.safety.firewall.manage: true`. `NodeProvision` workers
receive the NodePort rule during bootstrap. These are host UFW rules only; cloud security groups
and other network firewalls must separately allow the NodePort range for direct access to cloud
workers. The rules are additive and tagged; clearing `userFacingIP` removes the managed Nginx
config but leaves the firewall rules in place.

#### Provisioning a host that already runs workloads (`spec.safety`)

The standard flow assumes it owns the machine: it stops and disables
`unattended-upgrades`, runs `kubeadm reset`, `killall -9 crio conmon crun`, `crio wipe`,
`swapoff`, `sysctl --system`, reconfigures time synchronization, installs the runtime
package with `--force-overwrite`, and its teardown purges the NVIDIA container toolkit,
deletes `/etc/cdi`, `/etc/containers` and `/var/lib/containers` and runs `apt autoremove`.
On a shared GPU server that also runs Docker containers this can interrupt other people's
work. Set `spec.safety.mode: PreserveExisting` to provision such a host without disturbing
it (`Standard`, the default, is the historical behaviour; a RemoteCluster without
`spec.safety` is unchanged). Sample: `config/samples/infra_v1_remotecluster_preserve_existing.yaml`. The runbook for the Hallym DGX
(pre-install checklist, the RemoteCluster to apply, post-install checks, rollback and the open risks) is `docs/hallym-install.md`.

```yaml
spec:
  disableVPN: true            # required
  nodeInfo: { nodeType: control-plane, hardwareType: gpu }
  safety:
    mode: PreserveExisting
    gpuAllowList:             # required on a GPU node: nvidia-smi -L
      - "GPU-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
```

| Field | Meaning |
|---|---|
| `mode` | `Standard` (default) or `PreserveExisting`. |
| `gpuAllowList` | GPU UUIDs the platform may use. Required on a GPU node; each must exist and be idle. |
| `protectedServices`, `protectedFiles` | Added to the protected set (defaults below). Files may be globs. |
| `acknowledgedFindings` | Blocking findings a human accepts. Only `disk-low`, `gpu-allowlist-busy`, `existing-config-files` and `kubectl-shadowed` can be acknowledged. |
| `skipPackageVariants` | Extra PackageVariants not to create. The GPU Operator variant is created, with the driver, container toolkit, device plugin, MIG manager and DCGM forced off (a `starlark` function in its pipeline), so the host's own driver and NVIDIA runtimes stay in charge; only node feature discovery, GPU feature discovery and the DCGM exporter run. |
| `runtimeExcludePaths` | Files of the `cnlab-runtime` package that are not installed because the host already has them, typically `/usr/bin/runc` (owned by Docker's `containerd.io`). CRI-O then uses the host's runc. |
| `firewall.manage`, `firewall.podToHostPorts`, `firewall.apiServerCIDRs` | Opt in to ufw rules the operator adds (never removes). |

**What it does**

1. **Preflight (read-only).** Before anything is changed the operator reads the host and
   evaluates it. A finding that would disturb the host blocks provisioning: the
   RemoteCluster goes `Failed` with reason `SafetyBlocked`, does *not* consume the retry
   budget, and the preflight is re-run every minute until the cause is fixed.

   | Code | Blocks when | Acknowledgeable |
   |---|---|---|
   | `existing-kubernetes` | kubelet, crio, k3s, RKE2 or MicroK8s is running, or `/etc/kubernetes/{admin,kubelet}.conf` exists | no |
   | `ports-in-use` | a port Kubernetes needs (6443, 10250, 2379, ...) is taken | no |
   | `cidr-overlap` | a host route/address overlaps the pod (`10.244.0.0/16`) or service (`10.96.0.0/12`) range | no |
   | `hostname-invalid` | the hostname is not a valid node name (for example upper case) | no |
   | `vpn-not-supported` | `spec.disableVPN` is not `true` | no |
   | `gpu-allowlist-required` / `-unknown` | GPU node without an allow-list, or a UUID the host does not have | no |
   | `gpu-allowlist-busy` | an allow-listed GPU has a compute process | yes |
   | `disk-low` | less than 15% free on the filesystem of `/var/lib` (kubelet would be in DiskPressure) | yes |
   | `existing-config-files` | the host already has the Kubernetes/CRI-O apt definitions, `/etc/default/kubelet` or the kubelet CRI-O drop-in | yes |
| `runtime-runc-relocated` | (information, always shown) the runtime's own runc is installed at `/opt/cnlab/bin/runc` and CRI-O uses it; a host `/usr/bin/runc` (e.g. Docker's `containerd.io`) is never touched, so Docker can be installed or upgraded later without a file conflict. CRI-O and CRIU are the runtime's own: existing CRI-O/containers/CNI/CRIU configuration and runtimes are first backed up to `/var/lib/cnlab-provisioner/backup/<time>/existing-runtime.tgz`; a CRI-O/CRIU file owned by another package is diverted with `dpkg-divert` (given back on teardown). The install warns, and continues, when the private runc is older than the host's runc | not blocking |
   | `kubectl-shadowed` | the `kubectl` on `PATH` is k3s's embedded kubectl (a k3s leftover): it defaults to `/etc/rancher/k3s/k3s.yaml` and ignores `~/.kube/config`, which every kubectl step relies on. Remove or rename that link first | yes |

   Warnings and information (not blocking): active `ufw` (with the rules to add), running
   Docker containers, swap on, host clock not synchronized, existing container storage,
   k3s remnants.
2. **Baseline.** The first phase records the state of the protected set in
   `/var/lib/cnlab-provisioner/baseline.snap`: PID and start time of `docker`,
   `containerd`, `nvidia-fabricmanager`, `nvidia-dcgm`, `nvidia-persistenced`, `ssh`, and the
   SHA-256 of `/etc/docker/daemon.json`, `/etc/containerd/config.toml`,
   `/etc/nvidia-container-runtime/config.toml`, `/usr/local/nvidia/toolkit/*`, `/etc/cdi/*`,
   `/var/run/cdi/*`, the Docker/containerd/runc binaries, the NVIDIA toolkit binaries, the
   Docker and containerd unit files, the ufw rule files and `sshd_config`.
3. **Drift guard.** After every phase the protected state is compared with the baseline. A
   restarted service or a changed/removed file stops provisioning at once
   (`EnvironmentDrift`) and sets the annotation `infra.dcn.ssu.ac.kr/safety-halt`. The
   operator does not touch the host again until you have investigated and removed it:
   `kubectl annotate remotecluster <name> infra.dcn.ssu.ac.kr/safety-halt-`.
4. **Different steps.** Every apt install is simulated first and refused if it would remove,
   upgrade or downgrade an installed package (`SAFETY-APT`); the runtime package is installed
   without `--force-overwrite` after a check that none of its files already exists on the host
   (`SAFETY-COLLISION`); swap stays on (`failSwapOn: false`); sysctls are applied with
   `sysctl -w` and inotify limits are only raised; the clock is only checked; NFS is exported
   to the node and the pod range instead of `*`; CNI plugins never overwrite files; CRI-O is
   only started (nothing is wiped or killed); the nvidia-legacy CRI-O handler never writes
   into an existing `/usr/local/nvidia/toolkit`, which Docker's NVIDIA runtimes use.
5. **No GPU is exposed.** The node is not labelled `gpu=on` (that starts the GPU device
   plugin, which advertises every GPU of the host, busy ones included). The allow-list is
   recorded as the node annotation `infra.dcn.ssu.ac.kr/gpu-allowlist` and the label
   `infra.dcn.ssu.ac.kr/gpu-exposure=pending`. The GPU Operator is deployed with its driver,
   container toolkit, device plugin, MIG manager and DCGM switched off (a function in the
   `gpu-operator-variant` pipeline), so it runs on the host's own driver and toolkit. The Volcano
   vGPU device plugin variant gets a second function that sets `NVIDIA_VISIBLE_DEVICES` of the
   plugin and its monitor to the allow-list and takes both containers out of privileged mode
   (a privileged container is given every GPU whatever that variable says). Labelling the node
   `gpu=on` yourself, after agreeing it with the users, then exposes the allow-listed GPUs only.
   Check `kubectl get node -o jsonpath='{.status.allocatable}'`: `volcano.sh/vgpu-number` must be
   10 x the number of allow-listed GPUs. The plugin's hostPath volumes create `/usr/local/vgpu`
   on the host when it starts; the ledger does not know it, so remove it by hand if you take
   the plugin out again.
6. **Delete.** The teardown removes only what the node's ledger lists: the files the
   provisioner created (and only from a fixed list of paths), the systemd units it enabled,
   its NFS export lines and fstab entry, its ufw rules (by the `cnlab-provisioner` comment),
   and the packages it installed, unless purging them would remove anything else. It never
   runs `apt autoremove`, never touches `/etc/cdi`, `/etc/containers` or
   `/var/lib/containers`, and never purges the NVIDIA toolkit. The mode a node was
   provisioned with is recorded (`infra.dcn.ssu.ac.kr/provisioned-safety-mode`), so editing
   `spec.safety.mode` afterwards cannot make the teardown destructive.

**Known limits.** The guard covers what the operator runs over SSH. It does not cover what
the CNI, kube-proxy or the platform's PackageVariants do inside the cluster (Cilium installs
eBPF programs and iptables chains and adjusts some interface sysctls; the NFS server and
Longhorn's `iscsid` are host services). The interplay of an active `ufw` with the CNI must be
rehearsed on a machine with the same firewall policy before the real host; this is why
`firewall.manage` is opt-in. A user in the `docker` group can still start a container on a
GPU you gave to the platform; that needs an agreement with the users. Because no node is labelled `gpu=on` in this mode, the GPU device plugin (the Volcano
vGPU plugin) is not scheduled until you label the node yourself; when you do, it sees the
allow-listed GPUs only (see 5 above). If the allow-listed GPUs are in `nvidia-smi` as indexes
that can change after a reboot, prefer UUIDs, which the allow-list requires anyway.

#### Exposing GPUs to the platform (PreserveExisting)

The install leaves the vGPU plugin off on the shared host. Two independent, deliberate switches decide what the platform may use; the operator
changes neither after the install.

| Switch | Where | Effect |
|---|---|---|
| the node label `gpu=on` | `kubectl label node <node> gpu=on` | starts the Volcano vGPU device plugin (its nodeSelector is `gpu: "on"`) |
| the allow-list function | the mutator `preserve-existing-vgpu-allowlist` in the PackageVariant `volcano-vgpu-device-plugin-variant` (management cluster) | limits the shared-host plugin to `spec.safety.gpuAllowList` (`NVIDIA_VISIBLE_DEVICES` and `privileged: false` on the plugin and its monitor) |

The same function generates a second HelmRelease for AWS and GCP GPU workers
added through `NodeProvision`. Its DaemonSet targets GPU workers with the
cloud provider label and excludes nodes marked for restricted GPU exposure.
It exposes all GPUs attached to each cloud VM. The shared-host DaemonSet
excludes AWS and GCP workers.

In a PreserveExisting cluster, the GPU Operator's driver and toolkit installers
are disabled cluster-wide. Select a GPU-ready image via `spec.awsConfig.ami`
or `spec.gcpConfig.sourceImage` with a working NVIDIA driver, container toolkit,
and the CRI-O runtime handler required by the Volcano chart (typically
`nvidia-legacy`). For an already deployed allow list,
regenerate the core PackageVariants by removing the control-plane
`RemoteCluster` annotations `infra.dcn.ssu.ac.kr/core-variants-created` and
`infra.dcn.ssu.ac.kr/package-variants-created` after upgrading the controller.
Approve the resulting Porch package revision so Flux can install the cloud release.

**Allow-listed GPUs only:** label the node, nothing else. **All GPUs of the host:**

1. Agree it with the users first. The platform's vGPU limits (HAMi-core) bind the platform's pods only; a process of the host's
   owners on the same card shares its memory with them. Prefer to add idle GPUs.
2. Remove the allow-list function. On the management cluster: `kubectl edit packagevariant volcano-vgpu-device-plugin-variant` and
   delete the `configMap` mutator named `preserve-existing-vgpu-allowlist` (to add only some GPUs instead, edit the UUID list in
   its `source`). Approve the new package revision the way you approve any revision (the policy
   `approval.nephio.org/policy: initial` approves only the first one). The rehearsal proved the cluster side of this step:
   deleting that entry from the HelmRelease makes Flux roll the plugin, and the node then advertises 10 vGPU slices per GPU and
   registers every card; putting the entry back restores the allow-list. The Porch re-render and approval were not rehearsed.
3. `kubectl label node <node> gpu=on infra.dcn.ssu.ac.kr/gpu-exposure=exposed --overwrite`
4. Check, as root on the node (`export KUBECONFIG=/etc/kubernetes/admin.conf`):
   `kubectl -n kube-system get pods -l name=volcano-device-plugin` (Running 2/2),
   `kubectl get node -o jsonpath='{.items[0].status.allocatable}'` (`volcano.sh/vgpu-number` = 10 x the GPUs exposed),
   `kubectl -n kube-system exec ds/volcano-device-plugin -c volcano-device-plugin -- nvidia-smi -L` (lists the GPUs exposed),
   and the node annotation `volcano.sh/node-vgpu-register` (one entry per card; this is what the platform's inventory reads).
5. Set the team quotas in the admin portal (Capacity) to what is now on offer.

To go back: put the mutator back (or restore the PackageVariant) and `kubectl label node <node> gpu-`. Pods that hold vGPUs
keep running while the plugin restarts. The plugin creates `/usr/local/vgpu` on the host (not in the ledger): remove it by hand
if you take the plugin out for good.

**What the platform does while `gpu=on` is withheld** (read from the code, not rehearsed with the platform's own pods):

- Works: sign-in and Keycloak, teams, storage and quotas, git, images, the admin pages, node pages, and the DCGM-based GPU
  dashboards and alerts. DCGM reads every GPU of the host (the rehearsal saw the owners' busy GPU at 100 %).
- The GPU inventory is read from the GPU Operator's feature labels (`nvidia.com/gpu.count`), so the platform lists ALL the
  host's GPUs, not the allow-list, and when a node advertises no vGPU resource it counts one slot per card
  (`core/k8s.py` `_detect_gpu`). The admin dashboard and the Capacity pages therefore show those GPUs as free capacity, the
  "is there a GPU node" check (`gpu/node_availability.py`) passes, and the node is labelled `cnlab.io/gpu-mode=vgpu`
  automatically (`gpu/mig_cluster.py` `ensure_mode_labels`).
- A GPU workspace, training job or deployment is therefore accepted and created, and its pod stays Pending: Volcano finds no
  `volcano.sh/vgpu-number`. The pending-reason notice only matches `nvidia.com/gpu` messages, so the UI may not explain why.
  Tell the users, or keep GPU profiles unpublished, until the node is exposed.
- Per-user and per-job GPU usage ("My GPU usage", train-job GPU figures) are empty: they need pods that hold vGPUs.
- A node with GPUs is never part of the CPU pool (`core/k8s.py` `list_cpu_nodes`), with or without `gpu=on`. On a single-node
  GPU server, CPU-only workspaces have no node to run on.
- The platform's standalone DCGM DaemonSet (`k8s/monitoring/dcgm-exporter.yaml`) requires the label `hardware-type=gpu`; the
  operator labels a one-box GPU control-plane node `hardware-type=cpu` and puts the GPU in
  `infra.dcn.ssu.ac.kr/hardware-type=gpu`, so that DaemonSet does not schedule there. The GPU Operator's own DCGM exporter does
  (it is the one the rehearsal checked).

**What the install changes on the host while it runs** (all removed again by the teardown, which the rehearsal verified):
Cilium's agent sets `net.ipv4.conf.all.rp_filter` to 0 and writes `/etc/sysctl.d/99-zzz-override_cilium.conf`, and adds iptables
chains and jump rules (kube-proxy runs in IPVS mode: `KUBE-*`, Cilium: `CILIUM_*`), an `ip rule` for table 2004, pinned BPF
objects and a cgroup mount. The ledger records the host's `rp_filter` before Cilium starts; the teardown deletes the drop-in,
restores the value, removes the chains and the jump rules that point at them (never a table flush, never Docker's or ufw's),
the `ip rule`, the pins and the mount, the controller's `kubeconfig-refresh` script and timer, and the `/tmp/catalog` and
`/tmp/remote-cluster-provisioner` clones of the Addons phase. Left on purpose: kernel modules (`ip_vs`, `br_netfilter`,
`overlay`; unloading `br_netfilter` takes the `bridge` module and every Docker bridge with it) and the kernel's IPVS table
(inert once `kube-ipvs0` is gone). Docker, its bridges, published ports and ufw were identical before and after.

### 5.2 `NodeProvisionNetConfig` — shared cluster settings

Normally created and kept up to date for you automatically (see [§8.1](#81-remotecluster-createupdatedelete)),
but you can also apply it directly on a remote cluster you're testing in isolation:

```yaml
apiVersion: ml.dcn.ssu.ac.kr/v1alpha1
kind: NodeProvisionNetConfig
metadata:
  name: my-cluster-netconfig
spec:
  clusterName: my-cluster
  disableVPN: false             # true = cluster without WireGuard; vpnRange/vpnServerPublicConfig are then unused
  vpnRange: "10.9.0.0/24"
  vpnServerPublicConfig:
    publicIP: "13.215.206.108"
    sshPort: "22"
    sshUsername: ubuntu
    vpnPort: "51820"
    vpnSshCredentialsRef:
      name: vpn-server-secret
      namespace: default
      key: id_rsa
  softwareConfig:
    kubernetesVersion: "v1.34.2"
    insecureRegistries:         # optional; see "Insecure (plain-HTTP) registries" below
      - harbor.example.com:30002
    cnlabRuntime:
      registry: "ghcr.io"
      repository: "vitu-mafeni/cnlab-runtime"
      version: "1.0.0-beta"
      orasVersion: "1.3.2"
      credentialsRef:
        name: cnlab-runtime-registry
        namespace: default
```

**Which NetConfig does a `NodeProvision` use?** `spec.clusterName` of the `NodeProvision` selects
the `NodeProvisionNetConfig` whose `spec.clusterName` is equal (`RemoteCluster.spec.clusterName`
is what the controller writes there). Provisioning fails with a clear error when none, or more
than one, matches. For backward compatibility the field may be left empty **only while the
namespace holds exactly one `NodeProvisionNetConfig`**: that one is then used, as before. As soon
as a namespace holds several (several clusters), a `NodeProvision` without `spec.clusterName`
is failed (without consuming a retry) with an error asking you to set it — the controller never
guesses, because a wrong pick would use another cluster's VPN range, VPN mode, pre-pull images
and registry secret. A VPN peer is likewise never released from a guessed config when such a node
is deleted: deletion keeps reporting the error until `spec.clusterName` is set.

#### Insecure (plain-HTTP) registries

`softwareConfig.insecureRegistries` (also on `RemoteCluster.spec.nodeInfo.softwareConfig`, which
syncs it here, including clearing it when removed) lists registries (`host` or `host:port`, e.g.
`harbor.example.com:30002`) that are served over **plain HTTP or with an untrusted certificate**.
Every node the operator provisions — on-prem control-plane/worker (`RemoteCluster`), on-prem,
AWS and GCP `NodeProvision` — gets a `/etc/containers/registries.conf.d/50-insecure-<host>.conf`
drop-in with `insecure = true`, written **before** CRI-O (re)starts. Use it for registries that
other workloads pull from but that are not in `imagePrepulls`.

- Entries are bare `host` or `host:port` (port 1-65535): no `http://`, path, spaces, quotes or
  shell characters; at most 32. An invalid entry is rejected by the CRD and, on the controller
  side, fails the `RemoteCluster` (condition/message `InvalidInsecureRegistries`) or the
  `NodeProvision` with a message naming the entry.
- **Backward compatibility:** the registry host of every fully-qualified image in `imagePrepulls`
  (e.g. `harbor.example.com:30002` from `harbor.example.com:30002/team/img:1`) is **also** marked
  insecure, exactly as before. The effective list is the de-duplicated, sorted union of both.
  There is no opt-out for the derived hosts.
- **Already-provisioned nodes** are not touched, and CRI-O only reads `registries.conf.d` when it
  starts. On each existing node run once (ideally after cordoning/draining it, since restarting
  CRI-O restarts its containers):

  ```bash
  sudo mkdir -p /etc/containers/registries.conf.d
  sudo tee /etc/containers/registries.conf.d/50-insecure-harbor-example-com-30002.conf >/dev/null <<'EOF'
  [[registry]]
  location = "harbor.example.com:30002"
  insecure = true
  EOF
  sudo systemctl restart crio
  ```

  (the file name is only a label: `.` and `:` in the host are replaced by `-`).

`disableVPN` is normally set for you: the control-plane `RemoteCluster` publishes it here, and every
`NodeProvision` reads it (see [§5.1](#51-remotecluster--createmanage-a-cluster-from-the-management-cluster)
and [§7.5](#75-operational-notes)). Only set it by hand on a NetConfig you manage yourself, and
keep it consistent with the cluster's real mode.

> Older examples showed `softwareConfig.nvidiaDriverVersion`, `nvidiaContainerToolkitVersion`,
> and `k8sDevicePluginVersion`. **These are not fields of this resource** (the API server rejects
> them) — GPU driver/toolkit/device-plugin versions aren't configurable here; the controller does
> not install them for you.

### 5.3 `NodeProvision` — add a node from the remote cluster

**On-prem** (an existing host, reached over SSH):

```yaml
apiVersion: ml.dcn.ssu.ac.kr/v1alpha1
kind: NodeProvision
metadata:
  name: gpu-worker-01
  namespace: default
spec:
  provider: OnPrem
  clusterName: my-cluster        # which NodeProvisionNetConfig (spec.clusterName) to use; required when the namespace has several
  role: worker
  hardwareType: gpu              # controls which pre-pull images target this node
  nodeLabel: gpu
  ipAddress: 192.168.28.150
  sshPort: 22
  sshUsernameOverride: ubuntu
  credentialsRef:
    name: gpu-worker-01-ssh-secret
    namespace: default
    key: id_rsa
```

**AWS** (a new EC2 instance — most fields auto-resolve):

```yaml
apiVersion: ml.dcn.ssu.ac.kr/v1alpha1
kind: NodeProvision
metadata:
  name: aws-node-001
  namespace: default
spec:
  provider: AWS
  clusterName: my-cluster        # which NodeProvisionNetConfig (spec.clusterName) to use; required when the namespace has several
  role: worker
  nodeLabel: cpu                 # "cpu" → t3.xlarge | "gpu" → p3.2xlarge (auto-resolved)
  region: ap-northeast-2
  credentialsRef:
    name: aws-node-credentials
    namespace: default
  # awsConfig is entirely optional — every field below is auto-populated when omitted:
  # awsConfig:
  #   instanceType: p3.2xlarge   # overrides the nodeLabel → instance-type lookup
  #   ami: ami-0c9c942bd7bf113a2   # custom/private/shared image; or select by name:
  #   # amiName: "my-k8s-node-*"    # newest match among amiOwners (default: self)
  #   # amiOwners: [self]
  #   # rootSnapshotId: snap-xxxxxxxx  # boot the root volume from this snapshot
  #   vpcId: vpc-xxxxxxxx        # existing VPC to launch into (default: the region's default VPC)
  #   subnetId: subnet-xxxxxxxx  # existing subnet; its VPC is derived, or must match vpcId if both set
  #   securityGroupIds: [sg-xxxxxxxx]  # must be in the subnet's VPC; never modified
  #   disablePublicIp: false     # true for private subnets (needs NAT)
  #   keyPairName: my-keypair
  #   iamInstanceProfile: my-profile
  #   rootVolumeSizeGB: 100
  #   tags: {environment: production}
```

Important fields:

- **Custom images and snapshots (AWS)** — `awsConfig.ami` boots any AMI in `spec.region` (yours,
  shared with you, or public). Just before launch (and before any VPN peer is registered) the
  controller checks it exists, is `available`, EBS-backed, HVM, not Windows, and matches the instance
  type's architecture, and maps the **image's own root device name** (`/dev/sda1`, `/dev/xvda`, …) so
  `rootVolumeSizeGB` resizes the root instead of adding a second volume. An unset `rootVolumeSizeGB`
  grows to the image/snapshot size; an explicit smaller one is rejected. `awsConfig.amiName` (+
  `amiOwners`, default `self`) selects the newest available image whose name matches (wildcards
  allowed) and has a matching architecture; it is resolved once and recorded in `ami`. If both are
  set, `ami` wins. `awsConfig.rootSnapshotId` creates the root volume from an EBS snapshot (completed,
  in `spec.region`) while `ami` — or the default Ubuntu 22.04 — supplies architecture, boot mode and
  virtualization, so the snapshot must come from a compatible root volume. No AMI is registered, so
  nothing needs cleaning up when the node is deleted. The bootstrap installs packages with apt and
  needs cloud-init, so the image must be **Ubuntu 20.04 or newer**. Validation uses
  `ec2:DescribeImages/DescribeSnapshots/DescribeInstanceTypes` (a missing `DescribeInstanceTypes` only
  skips the architecture check).
- **`awsConfig.vpcId` / `subnetId` / `securityGroupIds`** launch the instance into an existing
  network instead of the region's default VPC. Set any of them: the VPC is taken from the subnet,
  else `vpcId`, else the security groups, else the region's default VPC (created if the region has
  none). The controller validates that everything exists in `spec.region`, that the subnet and
  every security group belong to that VPC, and that the subnet's AZ offers the instance type.
  When no subnet is given, one is picked from the VPC (only AZs offering the instance type;
  preferring default-for-AZ, then public-IP subnets, then lowest ID). A VPC or subnet you name
  never triggers default-VPC creation.
  - *Security groups:* `securityGroupIds` are attached as-is and never modified. If omitted, the
    VPC's default security group is used; only when the controller chose the whole network (nothing
    set) does it open SSH, and WireGuard when the VPN is enabled, on that group. For a VPC or subnet
    you named, the group's rules are left untouched — grant what you need yourself, or pass
    `securityGroupIds`.
  - *Private subnets:* set `awsConfig.disablePublicIp: true` to launch without a public IP. The node
    then needs a NAT gateway (or other egress) for package/image downloads and, with a VPN, to reach
    the VPN server. The controller warns in its log when the subnet has no `0.0.0.0/0` route, or
    routes through an internet gateway while `disablePublicIp` is set. Without a VPN the node IP is
    the instance's private IP, so the cluster must be able to route to it (peering, VPN, Direct Connect).
  - *IAM:* validation uses `ec2:DescribeVpcs/Subnets/SecurityGroups/RouteTables/InstanceTypeOfferings`.
    Missing `DescribeRouteTables` or `DescribeInstanceTypeOfferings` only skips those checks.
  - *No VPN (`disableVPN: true`):* every node must be able to route to the control plane, normally
    because they share one VPC (the node IP is the instance's private IP). When the control plane's
    API endpoint (from the cluster join command) is a private address (RFC1918 or `100.64.0.0/10`),
    the controller checks it lies inside the node's VPC CIDRs (primary and associated) and otherwise
    fails the node *before* creating or modifying anything, naming the endpoint and VPC. Hostnames
    and public addresses (an EIP can front a control plane inside the VPC) cannot be judged and are
    skipped. If the control plane is reachable by VPC peering or a transit gateway, set
    `awsConfig.skipControlPlaneVpcCheck: true`. Inside one VPC the default security group already
    allows node↔control-plane traffic (10250, 8472) *provided both use that group*; if the control
    plane has its own group, give the nodes `securityGroupIds` that allow it.
  - *Errors:* failures never leave resources behind — the checks run before a default VPC is
    created or any security-group rule is added. AWS errors shown in `status.message` and logs are
    reduced to `<code>: <message>` with ARNs, account IDs, request IDs and encoded authorization
    blobs redacted.
  - A spec that sets both `subnetId` and `securityGroupIds` is passed to EC2 without these
    pre-checks (EC2 rejects an inconsistent pair itself).
  - On GCP see "Network, images and snapshots" in [§5.4](#54-nodeprovision-on-google-cloud-gcp).
- **`disableVPN`** (default `false`) joins the node without a WireGuard tunnel — no VPN server
  connection, IP allocation, peer, WireGuard package or AWS security group rule. It is a property
  of the whole cluster, so you normally don't set it here: it is inherited from the cluster's
  `NodeProvisionNetConfig` (see `RemoteCluster.spec.disableVPN`), and setting it against a VPN
  cluster fails the provision. Use it only when the node is directly reachable from the
  controller and the control plane, **and** the control plane's API endpoint (the address in the
  kubeadm join command, i.e. what the control plane advertises) is reachable from the node. The
  node's own address becomes the kubelet node IP:
  - **OnPrem** — `spec.ipAddress`, which must be an IP actually bound to an interface on the
    node (a NATed public IP fails early with a clear error).
  - **AWS** — the instance's *private* IP (a public EC2 IP is NATed and cannot be a kubelet node
    IP), so the control plane must be able to route to it (same or peered VPC).
  - **GCP** — the instance's *internal* (VPC) IP, for the same reason; see [§5.4](#54-nodeprovision-on-google-cloud-gcp).

  Set it when you create the resource; changing it on an existing node is not supported.
- **`nodeLabel`** drives the AWS defaults — `"cpu"` → `t3.xlarge`, `"gpu"` → `p3.2xlarge`. Set
  `spec.awsConfig.instanceType` (or the top-level `spec.instanceType`) to pick an exact instance
  type instead.
- **`hardwareType`** (separate from `nodeLabel`) controls which pre-pull images target this node
  — only relevant for `gpu` nodes when your cluster config lists images to pre-pull.
- **`role`** — always `worker` in practice; this resource only ever joins nodes to an existing
  cluster, it never bootstraps a brand-new one (that's what `RemoteCluster` is for).
- **`credentialsRef.key`** — if omitted, the controller tries a few common key names
  automatically (`privateKey`, `id_rsa`, `ssh-privatekey`, `password`, `key`).

---

### 5.4 `NodeProvision` on Google Cloud (GCP)

`provider: GCP` creates a Compute Engine (GCE) VM, bootstraps it with a startup script (the same
bootstrap the AWS path renders into cloud-init: CRI-O, the cnlab-runtime, kubeadm packages,
WireGuard when a VPN is used, and `kubeadm join` with a reachability wait and retries) and joins it
to the cluster. The lifecycle mirrors AWS: `Validating` → (`ConfiguringVPN`) → `CreatingInstance` →
`WaitingForInstance` → `Bootstrapping` → `RegisteringNode` → (`PrePullingImages`) → `Ready`.

**Prerequisites**

- A GCP project with the **Compute Engine API** enabled (`gcloud services enable compute.googleapis.com`).
- A **service account** the controller uses, with a JSON key. It needs the permissions of
  `roles/compute.instanceAdmin.v1` (instances, disks, images, zone/machine/accelerator lookups) and
  `roles/compute.securityAdmin` (per-node firewall rules; optional, see "Firewall rules" below).
  Attaching a service account to the VM (`gcpConfig.serviceAccountEmail`) additionally needs
  `roles/iam.serviceAccountUser` on that account. On a Shared VPC add `roles/compute.networkUser` on
  the subnetwork and let the controller create firewall rules in the host project.
- A VPC network. The default is the `default` network; if your project has no `default` network (or it
  is custom-mode) set `gcpConfig.network` and `gcpConfig.subnetwork`.
- **Quota** for the machine type (and GPUs) in the region.
- An organisation policy that **enforces OS Login** (`compute.requireOsLogin`) is not supported: the
  controller logs in with an SSH key from instance metadata, which OS Login ignores.

**Secret format** — the service-account key JSON, under `credentials.json` (or `serviceAccountKey`;
or any key named in `credentialsRef.key`). Only `"type": "service_account"` keys are accepted. The
Secret must live in the NodeProvision's namespace. There is no MFA/STS equivalent: the Google client
libraries renew OAuth2 tokens from the key themselves.

```bash
kubectl create secret generic gcp-node-credentials -n default \
  --from-file=credentials.json=./sa-key.json
```

**Location** — `spec.gcpConfig.zone` (e.g. `us-central1-a`) is authoritative. `spec.region` is
optional and, when both are set, must be the zone's region. With only `region`, the controller picks
the first `UP` zone of that region that offers the machine type (and GPU) and records it in
`gcpConfig.zone`. The machine type is the top-level `spec.instanceType`
(`nodeLabel: cpu` → `e2-standard-4`; `nodeLabel: gpu` → `n1-standard-8` + one `nvidia-tesla-t4`).
Resolved defaults (project from the key, zone, network, boot image — latest Ubuntu 22.04 LTS from
`ubuntu-os-cloud`) are patched into the spec on the first pass; values you set are never overwritten.

**With a VPN** (the default; the cluster runs WireGuard):

```yaml
apiVersion: ml.dcn.ssu.ac.kr/v1alpha1
kind: NodeProvision
metadata:
  name: gcp-node-001            # must be a valid GCE instance name (it becomes the instance + node name)
  namespace: default
spec:
  provider: GCP
  role: worker
  nodeLabel: cpu
  region: us-central1           # or set gcpConfig.zone instead
  credentialsRef:
    name: gcp-node-credentials
  # gcpConfig is optional — everything below is auto-populated when omitted:
  # gcpConfig:
  #   projectId: my-project
  #   zone: us-central1-a                  # or only spec.region: the controller picks a zone offering the machine type (+ accelerator)
  #   zoneFallback: true                   # try the region's other zones on a capacity error (default: true without zone, false with one)
  #   network: default              # or projects/<host>/global/networks/<vpc> (Shared VPC); derived from subnetwork when unset
  #   subnetwork: default           # name, regions/<r>/subnetworks/<n> or projects/<p>/regions/<r>/subnetworks/<n>
  #   imageFamily: ubuntu-2204-lts  # the default; or a custom image:
  #   # sourceImage: my-golden-image
  #   # sourceSnapshot: my-boot-snapshot   # boots from a snapshot; excludes the image fields
  #   disableExternalIP: false      # true for private subnets (needs Cloud NAT)
  #   bootDiskSizeGB: 100
  #   bootDiskType: pd-ssd                 # default: chosen by machine series (see below)
  #   labels: {team: ml}
  #   networkTags: [ml-nodes]
  #   spot: false
```

The controller registers a WireGuard peer on the VPN server before the VM boots; the node reaches the
control plane over `wg0` and its kubelet node IP is the tunnel IP.

**Without a VPN** (`disableVPN: true` on the control-plane `RemoteCluster`, inherited by the node):

```yaml
apiVersion: ml.dcn.ssu.ac.kr/v1alpha1
kind: NodeProvision
metadata:
  name: gcp-node-002
  namespace: default
spec:
  provider: GCP
  role: worker
  nodeLabel: gpu                # n1-standard-8 + 1x nvidia-tesla-t4
  hardwareType: gpu
  gcpConfig:
    zone: europe-west4-a
    firewallSourceRanges: ["172.20.0.0/16"]   # the control plane / controller (default: RFC1918 + the node's subnet)
  credentialsRef:
    name: gcp-node-credentials
```

No VPN server is contacted. The kubelet node IP is the VM's **internal** IP (read from the GCE
metadata server), so the control plane must be able to route to it (same VPC, VPC peering, Cloud
VPN/Interconnect), and the control plane's API endpoint must be reachable from the VM.

**GPUs** — N1: `gcpConfig.accelerator: {type: nvidia-tesla-t4, count: 1}` (attachable types only). A2/A3/A4/G2/G4
machine types (`a2-highgpu-1g`, `g2-standard-8`, `g4-standard-12`, …) include their GPUs: leave `accelerator`
unset, or set it to the series' `-vws` workstation licence only (`nvidia-l4-vws` on g2,
`nvidia-rtx-pro-6000-vws` on g4) with `count` equal to the machine's GPU count (omit it to use that count).
Any other accelerator/machine combination is refused. GPU VMs use `onHostMaintenance: TERMINATE`. As on AWS,
the bootstrap installs no NVIDIA software: the GPU Operator owns the driver, container toolkit and CDI (leave
Secure Boot off, the default, so its driver loads). Only x86_64 series are accepted (t2a, c4a, n4a, a4x are refused).

**GPU request → machine type** — `ResolveDefaults` turns `gcpConfig.accelerator` into a valid machine type + accelerator:

- *Attached* GPUs (T4, P4, V100) stay on N1: the accelerator is kept and `count` is validated.
- *Built-in* GPUs (everything else): the accelerator name only selects the machine type; it is then **cleared**
  (built-in GPUs are not attached) and the substitution is logged and written to `status.message`. This happens only
  when `instanceType` is empty or is the generic default `n1-standard-8`. A machine type you chose yourself that
  conflicts with the accelerator is **never rewritten**: it fails permanently with the machine type to use.
- A count no machine carries fails permanently and lists the valid counts and machine types.
- `-vws` names (`nvidia-l4-vws`, `nvidia-rtx-pro-6000-vws`) are licences on g2/g4 and are kept; a non-`-vws` L4 / RTX PRO 6000
  name selects the machine type with nothing attached.
- `hardwareType: gpu` with neither `instanceType` nor `accelerator` is an error (a bare `nodeLabel: gpu` still defaults to N1 + 1 T4).

| GPU | `accelerator.type` | Attached / built in | Machine type → GPU count | Notes |
|---|---|---|---|---|
| NVIDIA T4 | `nvidia-tesla-t4` (`-vws`) | attached to N1 | n1-* → 1, 2, 4 | |
| NVIDIA P4 | `nvidia-tesla-p4` (`-vws`) | attached to N1 | n1-* → 1, 2, 4 | |
| NVIDIA V100 | `nvidia-tesla-v100` | attached to N1 | n1-* → 1, 2, 4, 8 | no `-vws` name on the GPU page |
| A100 40GB | `nvidia-tesla-a100` | built in (A2) | a2-highgpu-1g/2g/4g/8g → 1/2/4/8; a2-megagpu-16g → 16 | |
| A100 80GB | `nvidia-a100-80gb` | built in (A2 Ultra) | a2-ultragpu-1g/2g/4g/8g → 1/2/4/8 | |
| L4 | `nvidia-l4`; licence `nvidia-l4-vws` | built in (G2) | g2-standard-4/8/12/16/32 → 1; -24 → 2; -48 → 4; -96 → 8 | count 1 picks g2-standard-4 |
| H100 80GB | `nvidia-h100-80gb` | built in (A3 High / Edge) | a3-highgpu-1g/2g/4g/8g → 1/2/4/8; a3-edgegpu-8g → 8 | 1g/2g/4g: Spot or Flex-start only (set `spot: true`) |
| H100 Mega | `nvidia-h100-mega-80gb` | built in (A3 Mega) | a3-megagpu-8g → 8 | |
| H200 | `nvidia-h200-141gb` | built in (A3 Ultra) | a3-ultragpu-8g → 8 | |
| B200 | `nvidia-b200` | built in (A4) | a4-highgpu-8g → 8 | |
| GB200 | `nvidia-gb200` | built in (A4X) | a4x-highgpu-4g → 4 | Arm: refused (x86_64 only) |
| RTX PRO 6000 | `nvidia-rtx-pro-6000`; licence `nvidia-rtx-pro-6000-vws` | built in (G4) | g4-standard-48/96/192/384 → 1/2/4/8; g4-standard-6/12/24 → 1/8, 1/4, 1/2 | fractional sizes only via explicit `instanceType` |

Sources (Google Cloud docs, read 2026-11-11): <https://docs.cloud.google.com/compute/docs/gpus> (GPU platforms, accelerator names, machine-type
tables; "For these machine types, the GPU model is automatically attached to the instance."; "N1 machine types don't come with a set number of
attached GPUs. Instead, you specify the number of GPUs to attach when creating the instance."),
<https://docs.cloud.google.com/compute/docs/accelerator-optimized-machines>, <https://docs.cloud.google.com/compute/docs/gpus/gpu-regions-zones>.
Not confirmed (UNVERIFIED): that A4X is Arm (taken from the series table); whether V100 supports `-vws` (the regions page says "T4 or V100 vWS",
the GPU page says no — not accepted here); P100/K80 do not appear in the current docs and are not accepted.

**Zone fallback and capacity errors** — a zone can list a machine type and still have no capacity for it
(`ZONE_RESOURCE_POOL_EXHAUSTED`, `ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS`, "does not have enough resources",
"currently unavailable in the …"). `gcpConfig.zoneFallback` controls whether the other zones of the region are
tried then: it defaults to **true when only `spec.region` is given** (the controller records the choice in the
spec) and to **false when you name a `zone`**. Candidates are the `UP` zones of the region that offer the machine
type and, if set, the accelerator type (within its per-instance count limit): the named zone first, then the others
alphabetically. Only capacity errors move on to the next zone (GCE's "not supported in this zone with your
configuration" does too); invalid configuration, quota, permission, disk-type and machine-type-not-found errors never
do — they fail as before, with Google's text unchanged. The instance, its boot disk and any leftover of a failed
zone are deleted before the next zone is tried; subnetwork, firewall rules and the VPN peer are regional and are
created once. Each zone found without capacity is recorded in `status.exhaustedZones` immediately, so a controller
restart in the middle of a pass does not retry it. A fallback to another zone does **not** use one of the 5
`provisionRetryCount` attempts; only a pass over all candidates that finds nothing counts as one, fails with
`no capacity for <machine> (+ <accelerator>) in <zones tried>; tried all zones of <region>. Try again later or use
another region` (distinct from configuration errors) and is retried later with the normal backoff. If every zone says
the configuration is not supported there, the failure is permanent instead. `status.zone` shows where the node landed.

**Boot disk type, NIC and scheduling** — `gcpConfig.bootDiskType` is used verbatim when set (it must be offered
in the zone, checked with `diskTypes.list`). When unset the controller takes the first type of the series'
preference list (series = the part of `instanceType` before the first `-`; `custom-*` is N1) that the zone
offers, and if GCE still answers "disk type … cannot be used by … machine type" it retries once with the next
of `pd-balanced`, `hyperdisk-balanced`, `pd-ssd` (not counted as a provisioning retry). `bootDiskSizeGB` must meet
the disk type's minimum. Defaults (one table, `provider/gcp/series.go`):

| Series | Boot disk (preference) | nicType | onHostMaintenance |
|---|---|---|---|
| n1, n2, n2d, t2d, c2, c2d | pd-balanced, pd-ssd | VIRTIO_NET | MIGRATE |
| e2 | pd-balanced, pd-ssd | VIRTIO_NET | MIGRATE |
| m1, m2 | pd-balanced, pd-ssd, hyperdisk-balanced | VIRTIO_NET | MIGRATE |
| m3 | pd-balanced, pd-ssd, hyperdisk-balanced | GVNIC | MIGRATE |
| c3, c3d | pd-balanced, pd-ssd, hyperdisk-balanced | GVNIC | MIGRATE |
| h3 | pd-balanced, hyperdisk-balanced | GVNIC | MIGRATE |
| z3 | pd-balanced, pd-ssd, hyperdisk-balanced | GVNIC | not set (live migration depends on the Titanium SSD size) |
| c4, c4d, n4, m4 | hyperdisk-balanced | GVNIC | MIGRATE |
| any `*-metal` type (c3/c4/z3/x4 bare metal), x4 | hyperdisk-balanced | IDPF | TERMINATE (Spot refused) |
| a2, g2 (GPU) | pd-balanced, pd-ssd | VIRTIO_NET | TERMINATE |
| a3 highgpu/megagpu/edgegpu (GPU) | pd-balanced, pd-ssd, hyperdisk-balanced | GVNIC | TERMINATE |
| a3-ultragpu, a4, g4 (GPU) | hyperdisk-balanced | GVNIC | TERMINATE |
| N1 + `accelerator` | as n1 | VIRTIO_NET | TERMINATE |
| unknown series | pd-balanced, hyperdisk-balanced (+ create-time fallback) | API default | not set |

Sources (Google Cloud docs, checked 2026-11-10): general-purpose / compute- / memory- / storage- /
accelerator-optimized machines, machine-resource, disks/hyperdisks, using-gvnic, host-maintenance-overview,
setting-vm-host-options, gpus/about-gpus. Notes: Hyperdisk Balanced is listed for n1/n2/n2d/e2/c2d only behind
"contact your account team" and the docs tell you to use Persistent Disk for boot disks of 1st/2nd-generation
series, so it is not a default there; t2d, c2, a2 and g2 do not support it. Hyperdisk Balanced needs at least 4 GiB.
`a3-highgpu-1g/2g/4g` can only be created as Spot VMs (`gcpConfig.spot: true`); `a3-ultragpu` and `a4` need a
reservation, Spot or Flex-start capacity, which the spec cannot express beyond `spot`.
Accelerators: only T4, P4 (and their `-vws`) and V100 attach to N1; a2/a3/a4 have no vWS option.

Local SSDs are never requested (series that attach them, e.g. `-lssd` types, do so themselves). Errors that a
retry cannot fix (invalid configuration, quota, machine type not offered in the zone) fail the NodeProvision
immediately instead of using the 5 retries; Google's error text is kept in `status.message`. If the zone does not
offer the machine type, the message names the zones of the region that do.

**Firewall rules** — created per node, targeted at the node's own network tag, named
`np-<instance>-<wg|ssh|mgmt>`, and deleted with the node:

| Mode | Rule | Allows |
|---|---|---|
| VPN | `wg` | UDP `vpnPort` (default 51820) **from the VPN server's IP only** |
| VPN | `ssh` (only if `firewallSourceRanges` is set) | TCP 22 from those ranges — with a VPN, SSH travels inside the tunnel |
| no VPN | `mgmt` | TCP 22, TCP 10250 (kubelet), UDP 8472 (flannel VXLAN) and ICMP from `firewallSourceRanges` (default: RFC1918 **plus the node's own subnetwork range**, so a VPC outside RFC1918 such as `172.168.0.0/16` works) |

If the service account may not create firewall rules the controller logs a warning and carries on
(rules managed centrally); pre-create equivalent rules in that case.

**What is created and deleted** — the instance (boot disk auto-deleted), the firewall rules above, the
VPN peer (VPN mode) and the `<name>-ssh-key` Secret (the generated private key; its public half is
injected through the instance's `ssh-keys` metadata for user `ubuntu`, or `sshUsernameOverride`).
`status.instanceId` is the GCE instance name. A relaunch after a controller crash adopts the existing
instance (matched by name **and** the `nodeprovision-uid` label) instead of creating a second one; an
instance of the same name that belongs to something else is never adopted or deleted.

**Notes**

- The startup script (which embeds the registry token and, in VPN mode, the WireGuard private key) is
  stored in instance metadata and is readable by anyone with `compute.instances.get` on the project —
  the same exposure as EC2 user-data. Restrict that permission; the node needs no service account.
- Pods can reach the GCE metadata server unless you block `169.254.169.254` with a NetworkPolicy.
- Spot VMs (`spot: true`) are deleted when preempted; the NodeProvision then fails and retries.
- `disableExternalIP: true` creates the VM without a public address; give it Cloud NAT for package
  downloads (and, with a VPN, to reach the VPN server).

**Network, images and snapshots**

- **Network.** `gcpConfig.network` (a name, or `projects/<host>/global/networks/<n>` for a Shared VPC)
  and `gcpConfig.subnetwork` (a name in the network's project, `regions/<r>/subnetworks/<n>`,
  `projects/<p>/regions/<r>/subnetworks/<n>` or a URL) are validated before launch: the subnetwork
  must exist, be in the instance's region, be `PRIVATE` and `READY`, and belong to `network` when
  both are set. If `network` is unset it is taken from the subnetwork (otherwise it defaults to
  `default`). Custom-mode networks require a subnetwork. Firewall rules are created per node, scoped
  to the node's network tag, in the network's project (the host project on a Shared VPC). Set
  `disableExternalIP: true` for private subnets.
- **Custom image.** `gcpConfig.sourceImage` accepts a bare custom image name (looked up in
  `imageProject`, else the instance's project), `projects/<p>/global/images/<n>`,
  `…/images/family/<f>` or a URL. The image must be `READY`, x86_64 and not Windows; `DELETED` or
  `OBSOLETE` images are rejected and `DEPRECATED` ones only log a warning.
- **Snapshot.** `gcpConfig.sourceSnapshot` accepts a snapshot name (in the instance's project),
  `projects/<p>/global/snapshots/<n>` or a URL and creates the boot disk from it. It must be `READY`
  and not a Windows disk. Choose **one** boot source: `sourceSnapshot` cannot be combined with
  `sourceImage`, `imageFamily` or `imageProject`.
- **Disk size.** `bootDiskSizeGB` smaller than the image or snapshot is rejected; left unset it
  grows to fit (default 50).
- **Requirements.** The image or snapshot must be **Ubuntu 20.04 or newer** (the startup script uses
  apt and systemd). The service account needs read access (`compute.images.get` /
  `compute.snapshots.get`; `compute.imageUser` for images in another project). A snapshot's OS cannot
  be checked before boot, so this is documented rather than enforced.

**Preparing a custom image or snapshot (AWS and GCP)**

- **Base and agents.** Start from Ubuntu 20.04+. On **GCP** the bootstrap is delivered as
  `startup-script` metadata and run by the **Google guest agent** (`google-guest-agent`,
  `google-startup-scripts.service`) on every boot — *not* by cloud-init, so cloud-init logs (which
  will show "no user-data") say nothing about it. An image without the guest environment never runs
  the script and the node stays in `Bootstrapping`. On **AWS** the bootstrap is cloud-init user-data,
  so cloud-init must be enabled.
- **Images of bootstrapped nodes are fine.** The script records the instance that bootstrapped the
  disk (`/var/lib/node-bootstrap-instance`). When a *new* instance boots from an image or snapshot of
  a node that already joined, it detects the inherited state — a different recorded instance, or a
  `kubelet.conf` client certificate for another node — and resets it first (`kubeadm reset`, removes
  `/etc/kubernetes`, `/var/lib/kubelet`, the completion marker and, with a VPN, the old `wg0`
  config) before bootstrapping. A reboot of the same node is never reset, and nodes bootstrapped by
  older versions are recognised by their kubelet identity. Before this check existed, such a disk
  stopped at "Bootstrap already completed; nothing to do" and the node never registered.
- **Ubuntu 20.04 / cgroups v1.** Kubernetes ≥ 1.35 refuses cgroups v1 hosts unless `failCgroupV1` is
  `false` ("cgroups v1 support is deprecated … FailCgroupV1"), which includes Ubuntu 20.04. Every way a
  node is created handles it the same way on a cgroups v1 host: the control-plane `kubeadm init` writes
  `failCgroupV1: false` into the KubeletConfiguration, and every worker join — the AWS and GCP
  bootstrap, the on-prem `NodeProvision`, and `RemoteCluster` workers over SSH — runs
  `kubeadm join --ignore-preflight-errors=SystemVerification --patches=<dir>` with a kubelet patch
  setting `failCgroupV1: false`. cgroups v2 hosts (Ubuntu 22.04+) and Kubernetes < 1.35 are
  unchanged.
- **Recommended cleanup before imaging**: `sudo kubeadm reset -f`, `sudo rm -f /var/lib/node-bootstrap-*`,
  `sudo cloud-init clean --logs` and `sudo truncate -s 0 /etc/machine-id` (so every node gets its own
  machine id). Do not bake in VPN keys or registry tokens.
- **If a node never joins**, on the node: `sudo cat /var/lib/node-bootstrap-status` and
  `sudo tail -100 /var/log/node-bootstrap.log`. If neither exists the script never ran: on GCP check
  `systemctl status google-guest-agent` and `sudo journalctl -u google-startup-scripts.service`
  (or `gcloud compute instances get-serial-port-output <name> --zone <zone>`); on AWS check
  `/var/log/cloud-init-output.log`.

---

## 6. Examples

### 6.1 End-to-end: bootstrap a control plane, add a worker, scale with `NodeProvision`

**Step 1 — apply the SSH secret and control-plane `RemoteCluster`** (on the management cluster):

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Secret
metadata:
  name: cp-node-ssh-secret
type: Opaque
stringData:
  id_rsa: |
    -----BEGIN OPENSSH PRIVATE KEY-----
    ...
    -----END OPENSSH PRIVATE KEY-----
---
apiVersion: infra.dcn.ssu.ac.kr/v1
kind: RemoteCluster
metadata:
  name: ml-cluster-cp
spec:
  clusterName: ml-cluster
  host: 192.168.3.234
  port: "22"
  user: ubuntu
  nodeInfo:
    nodeType: control-plane
    hardwareType: cpu
    softwareConfig:
      kubernetesVersion: v1.34.2
  auth:
    sshPrivateKeySecretRef:
      name: cp-node-ssh-secret
      key: id_rsa
EOF
```

**Expect:** `status.phase` moves `"" → Provisioning` immediately, then stays `Provisioning` for
roughly 5–15 minutes while the control plane is installed. Watch it:

```bash
kubectl get remotecluster ml-cluster-cp -w
```

```
NAME             PHASE          MESSAGE
ml-cluster-cp    Provisioning   Provisioning in progress
ml-cluster-cp    Ready          Provisioned
```

Controller logs during this step (`kubectl logs -n remote-cluster-provisioner-system
deployment/remote-cluster-provisioner-controller-manager -f`) — an **illustrative transcript** of
what you'll typically see, for a cluster with `vpnConfig` configured (as in the full samples under
`config/samples/`). Exact timestamps and the number of "in progress" lines will vary with how long
the install actually takes on your hardware:

```
2026-09-08T10:15:03.412+0900   INFO    remotecluster   Starting provisioning node for cluster  {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster", "nodeType": "control-plane", "phase": ""}
2026-09-08T10:15:03.498+0900   INFO    remotecluster   Control plane init goroutine started    {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster", "startPhase": 0}
2026-09-08T10:15:33.501+0900   INFO    remotecluster   Control plane init in progress, requeueing      {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
2026-09-08T10:16:03.512+0900   INFO    remotecluster   Control plane init in progress, requeueing      {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
                                        ⋮  (repeats roughly every 30s while Kubernetes, the container runtime, networking, and ArgoCD are installed over SSH; typically 5-15 minutes)  ⋮
2026-09-08T10:23:41.220+0900   INFO    remotecluster   Control plane init completed    {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster", "joinCommand": true}
2026-09-08T10:23:42.005+0900   INFO    remotecluster   Kubeadm bootstrap token has never been explicitly refreshed; will refresh now  {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
2026-09-08T10:23:44.115+0900   INFO    remotecluster   Refreshed kubeadm bootstrap token       {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
2026-09-08T10:23:44.900+0900   INFO    remotecluster   Creating PackageVariants        {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
2026-09-08T10:23:45.760+0900   INFO    remotecluster   Core PackageVariants created — requeueing to allow platform sync before overlay step   {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster", "delay": "2m0s"}
2026-09-08T10:25:46.003+0900   INFO    remotecluster   Creating PackageVariants        {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
2026-09-08T10:25:47.410+0900   INFO    remotecluster   PackageVariants created; cluster is fully ready        {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster"}
2026-09-08T10:25:48.020+0900   INFO    remotecluster   Kubeadm bootstrap token still valid     {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster", "refreshedAt": "2026-09-08T10:23:44+09:00", "nextRefreshIn": "22h58m0s"}
2026-09-08T10:25:48.021+0900   INFO    remotecluster   Cluster fully ready     {"cluster": "ml-cluster-cp", "clusterName": "ml-cluster", "nextTokenRefreshIn": "22h58m0s"}
```

> A couple of lines appear more than once above — that's expected, not a duplicate or a retry: the
> platform stack is deployed in two waves (core, then the rest), and each wave's completion
> triggers its own follow-up check.

**Step 2 — add a worker** to the same `clusterName`:

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Secret
metadata:
  name: worker-01-ssh-secret
type: Opaque
stringData:
  id_rsa: |
    -----BEGIN OPENSSH PRIVATE KEY-----
    ...
    -----END OPENSSH PRIVATE KEY-----
---
apiVersion: infra.dcn.ssu.ac.kr/v1
kind: RemoteCluster
metadata:
  name: ml-cluster-worker-01
spec:
  clusterName: ml-cluster        # must match the control-plane's clusterName
  host: 192.168.3.235
  port: "22"
  user: ubuntu
  nodeInfo:
    nodeType: worker
    hardwareType: gpu
  auth:
    sshPrivateKeySecretRef:
      name: worker-01-ssh-secret
      key: id_rsa
EOF
```

**Expect:** once the control plane is confirmed `Ready`, this host is joined to it. On success the
resulting Kubernetes node is labeled so GPU-specific workloads (like image pre-pull jobs) can
schedule onto it.

Controller logs during this step — illustrative transcript, same caveats as Step 1. Note the gap:
joining a worker happens as one continuous step, so there's no repeated "in progress" line — the
log simply goes quiet for a few minutes between the first line and the last:

```
2026-09-08T10:31:02.104+0900   INFO    remotecluster   Synced VPN server config from control-plane     {"cluster": "ml-cluster-worker-01", "clusterName": "ml-cluster", "cp": "ml-cluster-cp"}
                                        ⋮  (no further log lines while the join runs over SSH — typically a few minutes)  ⋮
2026-09-08T10:34:18.760+0900   INFO    remotecluster   Worker node joined to cluster   {"cluster": "ml-cluster-worker-01", "clusterName": "ml-cluster"}
2026-09-08T10:34:19.902+0900   INFO    remotecluster   Labeled worker node for DaemonSet targeting     {"cluster": "ml-cluster-worker-01", "node": "ml-cluster-worker-01", "hardwareType": "gpu"}
```

**Step 3 — scale out with `NodeProvision`**, applied **on the remote cluster** (`ml-cluster`)
once it's up:

```bash
kubectl --kubeconfig=ml-cluster.kubeconfig apply -f config/samples/ml_v1alpha1_nodeprovision.yaml
```

That sample file applies, in order: the `NodeProvision` resource (`provider: OnPrem`), its SSH
Secret, a `NodeProvisionNetConfig` (harmless to re-apply — it will already exist from Step 1/2),
the registry credentials Secret, and the VPN server SSH Secret.

```bash
kubectl --kubeconfig=ml-cluster.kubeconfig get nodeprovision gpu-worker-01 -w
```

```
NAME            PHASE          MESSAGE
gpu-worker-01   Pending
gpu-worker-01   Provisioning   Validation successful
gpu-worker-01   Bootstrapping  On-prem bootstrap goroutine started
gpu-worker-01   RegisteringNode
gpu-worker-01   Joining
gpu-worker-01   Ready          Node reached Ready state
```

Controller logs during this step — illustrative transcript, same caveats as Step 1, this time on
the **remote cluster's** controller:

```
2026-09-08T11:02:10.301+0900   INFO    nodeprovision   Request received, starting provisioning         {"nodeprovision": "gpu-worker-01", "provider": "OnPrem"}
2026-09-08T11:02:10.940+0900   INFO    nodeprovision   Validation successful   {"nodeprovision": "gpu-worker-01"}
2026-09-08T11:02:11.205+0900   INFO    nodeprovision   On-prem bootstrap goroutine started     {"nodeprovision": "gpu-worker-01"}
                                        ⋮  (installing Kubernetes and the container runtime over SSH — typically several minutes)  ⋮
2026-09-08T11:07:52.114+0900   INFO    nodeprovision   On-prem bootstrap completed     {"nodeprovision": "gpu-worker-01"}
2026-09-08T11:07:52.560+0900   INFO    nodeprovision   On-prem node provisioned, waiting for cluster join      {"nodeprovision": "gpu-worker-01"}
2026-09-08T11:08:22.601+0900   INFO    nodeprovision   Node not yet visible in cluster — waiting for kubelet to register      {"nodeprovision": "gpu-worker-01"}
2026-09-08T11:08:52.744+0900   INFO    nodeprovision   Node registered with control plane      {"nodeprovision": "gpu-worker-01", "nodeName": "gpu-worker-01"}
2026-09-08T11:08:53.310+0900   INFO    nodeprovision   Stamped ownership metadata on node      {"nodeprovision": "gpu-worker-01", "hardwareType": "gpu"}
2026-09-08T11:08:53.815+0900   INFO    nodeprovision   Node reached Ready state        {"nodeprovision": "gpu-worker-01"}
```

Confirm the node joined:

```bash
kubectl --kubeconfig=ml-cluster.kubeconfig get nodes -l infra.dcn.ssu.ac.kr/worker=true
```

### 6.2 Example: rotating registry credentials

```bash
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Secret
metadata:
  name: cnlab-runtime-registry
type: Opaque
stringData:
  username: "your-github-username"
  token: "ghp_newtoken..."
EOF
```

No restart needed. The change is picked up automatically — the management cluster pushes it out
to the remote cluster's shared config, and each node re-authenticates with the registry the next
time it checks.

Expected log line (management side):

```
INFO  cnlab-runtime credentials changed — syncing to remote cluster
```

Expected log line (remote side, per node):

```
INFO  Runtime registry credentials changed — syncing to node via oras login
INFO  Runtime registry credentials synced to node
```

---

## 7. Logs & Troubleshooting

### 7.1 Viewing/filtering controller logs

```bash
# Follow the controller (same command on both the management cluster
# and every remote cluster — namespace is always
# remote-cluster-provisioner-system)
kubectl logs -n remote-cluster-provisioner-system \
  deployment/remote-cluster-provisioner-controller-manager -f

# Filter for a specific RemoteCluster or NodeProvision by name
kubectl logs -n remote-cluster-provisioner-system \
  deployment/remote-cluster-provisioner-controller-manager | grep 'ml-cluster-cp'

# Filter for failures only
kubectl logs -n remote-cluster-provisioner-system \
  deployment/remote-cluster-provisioner-controller-manager | grep -i error
```

By default, logs print in a human-readable console format (timestamp, level, a short logger name,
the message, then any extra details as key/value pairs) rather than JSON — that's fine to read
directly, or to pipe through `grep`/`jq`-style tools if your log format needs adjusting for your
log pipeline.

### 7.2 Representative example logs

> Labeled **representative** — these are typical messages you'll see, but the exact surrounding
> details (cluster name, attempt numbers, timestamps) will vary per run.

**Normal cluster provisioning:**

```
INFO  Starting provisioning node for cluster            cluster=ml-cluster-cp clusterName=ml-cluster nodeType=control-plane
INFO  Control plane init goroutine started               startPhase=0
INFO  Control plane init in progress, requeueing
INFO  Control plane init completed                        joinCommand=true
INFO  Cluster fully ready                                  nextTokenRefreshIn=23h0m0s
```

**Join-token refresh (automatic, roughly every 23 hours):**

```
INFO  Kubeadm bootstrap token due for refresh
INFO  Refreshed kubeadm bootstrap token
INFO  Kubeadm bootstrap token still valid                 refreshedAt=... nextRefreshIn=21h0m0s
```

**Retry / terminal failure:**

```
ERROR RemoteCluster provisioning failed — will retry       attempt=2 maxRetries=5
ERROR RemoteCluster provisioning reached retry limit — no further retries   attempts=5 maxRetries=5
```

**Registry credential sync:**

```
INFO  cnlab-runtime credentials changed — syncing to remote cluster
ERROR cnlab-runtime credential sync reached retry limit — no further retries
```

**Normal on-prem node provisioning:**

```
INFO  Request received, starting provisioning
INFO  Validation successful
INFO  On-prem bootstrap goroutine started
INFO  On-prem bootstrap completed
INFO  On-prem node provisioned, waiting for cluster join
INFO  Node not yet visible in cluster — waiting for kubelet to register
INFO  Node registered with control plane
INFO  Stamped ownership metadata on node
INFO  Node reached Ready state
```

**AWS node provisioning:**

```
INFO  AWS validation successful
INFO  Resolved instance type from nodeLabel
INFO  Resolved AMI
INFO  Resolved network config
INFO  Resolved EC2 key pair
INFO  Creating EC2 instance
INFO  EC2 instance created
INFO  EC2 instance created, waiting for it to become running
INFO  EC2 instance running
INFO  Executing cloud-init bootstrap
```

**Stall / retry:**

```
INFO  NodeProvision stalled without an InstanceID, failing for retry
INFO  On-prem bootstrap stalled with no progress, failing for retry
INFO  Node registration stalled, failing for retry
INFO  NodeProvision in terminal Failed state — retry limit reached, manual intervention required
INFO  Retrying NodeProvision after failure — releasing stale VPN IP and resetting phase
```

**Deletion:**

```
INFO  Deprovisioning RemoteCluster
INFO  Resetting node via SSH
INFO  Node reset complete
INFO  Removed WireGuard peer from VPN server
INFO  RemoteCluster cleanup complete
```

### 7.3 Common errors & how to resolve them

| Symptom / log message | Likely cause | Resolution |
|---|---|---|
| `SSHConnectionFailed` in `status.message` | Host unreachable, wrong credentials, or the VPN isn't up yet | Verify `spec.host`/`spec.vpnConfig.ip` is reachable; check the Secret's key name matches what you referenced |
| `RemoteCluster provisioning reached retry limit — no further retries` | 5 consecutive failures | Fix the underlying issue (see `status.message`), then reset: `kubectl patch remotecluster <name> --subresource=status --type=merge -p '{"status":{"provisionRetryCount":0}}'` |
| `NodeProvision in terminal Failed state` | 5 consecutive failures on the remote side | `kubectl patch nodeprovision <name> --subresource=status --type=merge -p '{"status":{"provisionRetryCount":0}}'` |
| `cnlab-runtime credential sync reached retry limit` | VPN link between clusters may be down, or the credentials Secret is malformed | Check VPN connectivity; reset via `kubectl patch remotecluster <name> --subresource=status --type=merge -p '{"status":{"cnlabSyncRetryCount":0}}'` |
| Node stuck in `Bootstrapping` | Install is legitimately still running (5–15 min is normal), or it's genuinely hung | `kubectl get nodeprovision <name> -o jsonpath='{.status.message}'`; SSH in and check `sudo fuser /var/lib/dpkg/lock-frontend` and `tail -50 /var/log/node-provision.log` |
| `NodeProvision` failed with `image validation failed: … is not available in region …` (AWS) | `awsConfig.ami` does not exist, is private to another account, or lives in a different region | Copy or share the AMI to `spec.region`, or fix the ID; `awsConfig.amiName` can select one by name |
| `AMI … is arm64 but instance type … runs x86_64` / `not EBS-backed` / `Windows image` (AWS) | The AMI does not fit the instance type or the bootstrap | Use an Ubuntu 20.04+ EBS/HVM AMI with the instance type's architecture |
| `rootVolumeSizeGB … is smaller than the root volume of …` (AWS) / `bootDiskSizeGB … is smaller than the boot source` (GCP) | The explicit disk size is below the image/snapshot size | Raise it, or leave it unset to grow automatically |
| `AWS network validation failed: the control plane's API endpoint … is not inside VPC …` | Without a VPN the node's VPC does not contain the control plane's private endpoint | Set `awsConfig.vpcId`/`subnetId` to the control plane's VPC; if it is reachable by peering/transit gateway set `awsConfig.skipControlPlaneVpcCheck: true` |
| `spec.awsConfig.subnetId … belongs to VPC …` / `security group … belongs to VPC …` | `vpcId`, `subnetId` and `securityGroupIds` point at different VPCs | Make them agree (the subnet decides the VPC) |
| `sourceSnapshot cannot be combined with sourceImage, imageFamily or imageProject` (GCP) | Two boot sources set | Keep only one |
| `subnetwork … belongs to network …` / `is in region …` (GCP) | `gcpConfig.subnetwork` does not match `network` or the instance's region | Fix `network`/`subnetwork`, or drop `network` to derive it from the subnetwork |
| GCP node stuck in `Bootstrapping`; no `/var/log/node-bootstrap.log`; cloud-init shows no user-data | GCP runs the bootstrap from `startup-script` metadata via the Google guest agent, not cloud-init; a custom image without the guest environment never runs it | Install/enable `google-guest-agent` in the image; check `sudo journalctl -u google-startup-scripts.service` |
| Node booted from a custom image/snapshot of a joined node never registers; log says `Bootstrap already completed; nothing to do` | The image carried the old node's completion marker and kubelet identity | Use a controller version with the image-state reset (it detects and clears inherited state); see "Preparing a custom image or snapshot" in [§5.4](#54-nodeprovision-on-google-cloud-gcp) |
| `opening SSH connection for credential sync … dial tcp <ip>:0: connection refused` | `spec.sshPort` is unset on cloud nodes and was dialled as port 0 | Fixed: the port now defaults to 22 |
| `kubeadm join` (or `init`) fails with `[ERROR SystemVerification]: cgroups v1 support is deprecated …` | The node runs cgroups v1 (e.g. Ubuntu 20.04) with Kubernetes ≥ 1.35 | Use a controller version with the cgroups v1 handling (all paths apply `failCgroupV1: false` and skip that preflight); or use Ubuntu 22.04+ (cgroups v2) |
| Registry pull returns `unauthorized` | Registry credentials missing/empty in the cluster's shared config | Apply the registry credentials Secret (or re-apply the sample, which includes it) |
| Networking plugins missing after cluster install | An install step was interrupted | Manually install the CNI plugins bundle (`v1.5.1`) to `/opt/cni/bin` on the affected node |
| GitOps platform resources not appearing / stuck | The platform hasn't synced the new cluster's repository yet, or a stale resource exists from a previous attempt | Check your Nephio/Porch resources; delete stale ones to force re-creation |
| Login page works after cluster is Ready, but auth fails | The identity provider's Service selector doesn't match its pod labels | Patch the Service's selector to match (see your platform's docs) |
| A `NodeProvision` never advances past `RegisteringNode` | Node isn't visible yet — kubelet failed to register, or its VPN IP doesn't match any Node's address | SSH into the node, check the Kubernetes agent status, and check the VPN peer list on both the node and VPN server |
| `VPNModeMismatch` condition on a `RemoteCluster` worker (or a `NodeProvision` failed with "spec.disableVPN is set but ... runs with the VPN") | The node's VPN mode differs from its cluster's | See [§7.5](#75-operational-notes): make the worker's `disableVPN` match the control-plane (usually just unset it) |
| `VPNModeChangeIgnored` condition | `spec.disableVPN` was edited after the node was provisioned | Nothing breaks; the provisioned mode is kept. Revert the edit, or delete and re-create the node to change its mode |
| `WorkerFinalizeFailed` condition on a worker `RemoteCluster` | The worker joined, but recording its Ready status / IP on the control-plane failed (e.g. SSH to the control-plane) | The controller retries automatically; fix SSH reachability to the control-plane (see `status.message`) and wait — no manual reset is needed |
| SSH fails with a host key error, or `cannot load SSH_KNOWN_HOSTS_FILE` | `SSH_KNOWN_HOSTS_FILE` is set and the host is not listed / the file is unreadable | Add the host's key (of the type it offers) to the file, or fix the mount/path; see [§3.3](#33-permissions) |
| `NodeProvision` failed with "namespace ... has N NodeProvisionNetConfigs ... does not set spec.clusterName" (or "N NodeProvisionNetConfigs ... have spec.clusterName ...") | Several clusters share a namespace and the node does not say which one it joins (or two NetConfigs claim the same `clusterName`) | Set `spec.clusterName` on the `NodeProvision` to the cluster's `clusterName`; make each `NodeProvisionNetConfig.spec.clusterName` unique ([§5.2](#52-nodeprovisionnetconfig--shared-cluster-settings)). The retry budget is not consumed |
| `no NodeProvisionNetConfig with spec.clusterName "x"` in the controller log | The `NodeProvision`'s `spec.clusterName` matches no NetConfig (typo, or the cluster's NetConfig is not synced yet) | Fix the name, or wait for the `RemoteCluster` sync; the node requeues |
| `InvalidInsecureRegistries` / `insecureRegistries[i]: ... is not a valid registry host[:port]` | An `insecureRegistries` entry has a scheme, path, spaces, quotes, or a bad port | Use bare `host` or `host:port` ([§5.2](#52-nodeprovisionnetconfig--shared-cluster-settings)) |
| Pull fails with `server gave HTTP response to HTTPS client` on a node | The registry is plain HTTP but is not in `insecureRegistries` / `imagePrepulls`, or the node was provisioned before it was added, or CRI-O was not restarted | Add it to `insecureRegistries`; on existing nodes apply the one-time drop-in + `systemctl restart crio` from [§5.2](#52-nodeprovisionnetconfig--shared-cluster-settings) |
| `not yet implemented` error for an Azure `provider` | Only `AWS`, `GCP` and `OnPrem` are supported today | Use one of those |
| GCP: `permission denied` / `GCP quota exceeded` / `no capacity` in `status.message` | The service account lacks a role or the Compute Engine API is off; the project quota for the machine type/GPU is used up; or the zone has no capacity | Grant the roles in [§5.4](#54-nodeprovision-on-google-cloud-gcp), enable the API, raise the quota, or set another `gcpConfig.zone` |
| GCP: `instance ... belongs to something else` / name already in use | An instance with the NodeProvision's name exists in the zone but was not created for it | Rename the NodeProvision or delete the stray instance; the controller never adopts or deletes it |
| GCP node stuck in `Bootstrapping`, or `Joining` never completes | The startup script failed, or (no VPN) the control plane cannot route to the VM's internal IP | `gcloud compute instances get-serial-port-output <name> --zone <zone>` and `sudo journalctl -u google-startup-scripts`; the log is `/var/log/node-bootstrap.log` |

### 7.4 Debugging / diagnostic commands

```bash
# Full status block for a RemoteCluster or NodeProvision
kubectl get remotecluster <name> -o yaml
kubectl get nodeprovision <name> -o yaml

# Full condition history (this list keeps every entry, not just the latest)
kubectl get remotecluster <name> -o jsonpath='{.status.conditions}' | jq

# Check what a stuck on-prem NodeProvision is doing
kubectl get nodeprovision <name> -o jsonpath='{.status.progress}{"\n"}{.status.message}'

# Inspect the image pre-pull job (GPU nodes only)
kubectl get jobs -l job-name=<nodeprovision-name>-prepull
kubectl logs job/<nodeprovision-name>-prepull

# On the remote control-plane host directly (bypasses the controller entirely)
ssh ubuntu@<cp-ip> 'sudo tail -50 /var/log/node-provision.log'
ssh ubuntu@<cp-ip> 'sudo crictl info'
ssh ubuntu@<cp-ip> 'wg show wg0'
```

### 7.5 Operational notes

**VPN mode conditions (`RemoteCluster.status.conditions`)**

- **`VPNModeMismatch`** — a worker's VPN mode disagrees with its control-plane's (the whole cluster
  must use one mode). An *unprovisioned* worker that sets `disableVPN: true` under a VPN
  control-plane is failed **without consuming a retry**; edit the worker to remove `disableVPN`
  (or change the control-plane) and it proceeds. A worker that is *already provisioned* is left
  untouched and re-checked every minute; re-provision the worker or the control-plane to make
  them agree. A `NodeProvision` in the same situation is set to `Failed` with the explanation in
  `status.message` (this one does count as a failure; reset `provisionRetryCount` after fixing the
  spec, see [§7.3](#73-common-errors--how-to-resolve-them)).
- **`VPNModeChangeIgnored`** — `spec.disableVPN` was changed on a node that is already
  provisioned. The mode the node was provisioned with (annotation
  `infra.dcn.ssu.ac.kr/provisioned-vpn-mode`, `vpn` or `novpn`) is authoritative and is what
  teardown uses; the edit is ignored. The condition clears when the spec matches again.
- **`WorkerFinalizeFailed`** — the worker has joined, but the follow-up bookkeeping (Ready status
  and its VPN/node IP entry on the control-plane) could not be completed. It is retried
  automatically and the pending IP is remembered in an annotation, so nothing is lost; resolve
  whatever the message says (typically SSH access to the control-plane).

**SSH host keys** — opt-in via `SSH_KNOWN_HOSTS_FILE`, fails closed for unlisted hosts; see
[§3.3](#33-permissions).

**AWS nodes**

- Instances are launched with **IMDSv2 required** (`HttpTokens: required`); IMDSv1 requests are
  rejected. The bootstrap script already uses IMDSv2 tokens; any other tooling on the node must too.
- The default IMDS hop limit (1) is kept, so the metadata service is **unreachable from containers/pods**
  on those nodes; workloads that need instance credentials must use another mechanism.
- Every instance (and its root volume) is tagged **`ml.dcn.ssu.ac.kr/nodeprovision-uid`** with the
  owning `NodeProvision`'s UID. The controller uses the tag to adopt or clean up an instance whose
  ID never reached `status` (for example a crash right after launch); do not remove or edit it.
  Launches are idempotent within one provisioning attempt (the EC2 client token combines the UID
  with `status.provisionRetryCount`), so a repeated launch call does not create a second instance;
  each retry after a failure terminates the old instance first and launches a fresh one.

**Failure, retry and deletion behaviour**

- **`NodeProvision` retries.** Before each retry of a failed AWS node the controller removes the
  joined Node, terminates the instance and releases its VPN peer, then clears the identity fields
  in `status`; if termination fails it waits and retries rather than resetting. An on-prem node that
  already registered in the cluster is left alone and provisioning resumes at the join step.
- **Terminal `Failed`.** When `provisionRetryCount` reaches the limit, AWS resources are released once
  (instance, Node, VPN peer; the status message gains `[resources released]`) so nothing keeps
  billing. Patching `status.provisionRetryCount` to 0 starts a fresh attempt. An already-registered
  on-prem node and its peer are deliberately not touched.
- **`NodeProvision` deletion.** The on-prem node reset runs once (annotation
  `ml.dcn.ssu.ac.kr/node-reset-done`). A failing VPN peer cleanup keeps the finalizer and is retried
  every 30 s; after 10 minutes it gives up loudly so an unreachable VPN server cannot block deletion.
- **`RemoteCluster` deletion.** Node drain/reset run once (annotation
  `infra.dcn.ssu.ac.kr/delete-node-cleanup-done`). Only deleting the **control-plane** removes the
  cluster's Porch repositories, Nephio tokens and PackageVariants; deleting a worker never does.
- **PackageVariants with several clusters.** Existing names (for example `harbor-variant`) are kept for
  the cluster that owns them. A second control-plane with a different `spec.clusterName` gets
  `<name>-<clusterName>` variants in the same namespace instead of failing; two control-planes with
  the *same* `clusterName` still share their objects.
- **Bootstrap token.** The control-plane reschedules itself to refresh the kubeadm bootstrap token
  before it expires; a token that is overdue is retried after one minute.
- **Redaction.** Secrets are redacted from `status.message` and logs (tokens, private keys, and values
  after `password`/`secret`/`token`/`key` style keys). Because the rule is deliberately broad, a
  diagnostic such as `secret: <word>` may lose the word that follows it.

**Shared checkpoint storage (every worker)** — each worker node mounts the control plane's
`/srv/nfs/k8s/checkpoint-storage` export at `/shared-pvc/checkpoint-storage` once it has joined. It
applies to every way a worker is created: the AWS and GCP bootstrap, the on-prem `NodeProvision`, and
`RemoteCluster` workers. The steps are the manual ones —

```bash
sudo apt-get update && sudo apt-get install -y nfs-common
sudo mkdir -p /shared-pvc/checkpoint-storage
sudo mount -t nfs <control-plane-ip>:/srv/nfs/k8s/checkpoint-storage /shared-pvc/checkpoint-storage
```

— where `<control-plane-ip>` is the host of the cluster's join command (the VPN IP, or the private
IP without a VPN: the address the node already reaches the control plane on). Details:

- *Idempotent and persistent.* Nothing is remounted if the path is already mounted, and an
  `/etc/fstab` entry (`nfs defaults,_netdev,nofail,x-systemd.automount`) is written, replacing any
  earlier entry for the same mount point and leaving other lines alone — so the mount comes back
  after a reboot (the GCE startup script exits early on reboot) even if the tunnel is not up yet, and
  a node re-created from an image of another cluster does not keep a stale server.
- *Never fails the node.* The mount is retried (5 time-bounded attempts) after the join; if it still
  cannot be mounted the node keeps going and the log shows `WARNING: could not mount …` (the
  `fstab` entry keeps retrying at boot). Check that the control plane's firewall / security group
  allows NFS (TCP/UDP 2049, and 111 for NFSv3) from the workers.
- *Control plane.* The NFS phase of a new control plane creates the directory under the existing
  `/srv/nfs/k8s` export. A control plane provisioned earlier lacks it: the worker creates it through
  the parent export (`no_root_squash`) the first time it mounts.
- *Where.* AWS/GCP: after the join in the bootstrap script (`/var/log/node-bootstrap.log`);
  on-prem `NodeProvision`: a step after the kubelet restart; `RemoteCluster` workers: a final
  "Shared Storage" phase (so the numbering of earlier phases is unchanged).

**Controller image** — the published image is **no longer obfuscated**. Obfuscation (garble)
is opt-in at build time with `--build-arg OBFUSCATE=true` (or the `OBFUSCATE` repository variable
for the publish workflow) and makes crash traces much harder to read.

---

## 8. Controller Lifecycle / Reconciliation

### 8.1 `RemoteCluster` create/update/delete

**Create:** the resource moves to `Provisioning`. For a **control-plane** node, Kubernetes,
container runtime, networking, and (if enabled) the GitOps agent are installed — this typically
takes 5–15 minutes and can be watched via `status.phase`/`status.message`. For a **worker**, it's
joined to the sibling `RemoteCluster` with the same `clusterName` — this requires that
control-plane to already be `Ready`. On success, the cluster's shared configuration
(`NodeProvisionNetConfig`) is created/updated, and the resource moves to `Ready`. For a
control-plane, this is followed by deploying the GitOps platform stack in two waves.

**Update:** a `Ready` cluster is periodically re-checked to keep its join token fresh (roughly
every 23 hours) and to catch any configuration drift (VPN settings, software versions, registry
credentials) between the `RemoteCluster` resource and the cluster's actual shared config. If a
provisioning attempt is interrupted partway (e.g. a controller restart), the next attempt resumes
from where it left off rather than starting the entire install over.

**Delete:** deleting a `RemoteCluster` cleanly tears the node back down — it's drained and removed
from the cluster (workers only), reset back to a bare host (Kubernetes, container runtime, and
networking uninstalled), and removed from the VPN. All of this cleanup is best-effort: an
unreachable or already-gone node never blocks the resource from being deleted.

### 8.2 `NodeProvision` create/update/delete

**Create:** the resource works through the phases shown in [§2.3](#23-nodeprovision-what-happens-phase-by-phase).
For AWS, unset fields (instance type, AMI, networking, key pair) are automatically resolved for
you. Once the node is visible in the cluster, it's labeled so GPU/CPU-specific workloads schedule
onto it correctly.

**Update:** a `Ready` node is periodically checked for registry-credential drift and
re-authenticates automatically if credentials changed. A `Failed` node below the retry limit is
automatically reset for a clean retry — you don't need to delete and recreate it.

**Delete:** the node is removed from the cluster, its cloud instance is terminated (AWS) or it's
reset back to a bare host (on-prem), and it's removed from the VPN.

### 8.3 Retries, failures, and recovery

Every provisioning failure is counted. After **5 consecutive failures**, the resource is left in a
terminal `Failed` state and stops retrying automatically — this is intentional, since repeated
failures against the same host usually mean something needs a human to look at (wrong
credentials, host down, disk full, etc.). Once you've fixed the underlying issue, reset the retry
counter to resume — the exact `kubectl patch` command for each resource type is in
[§7.3](#73-common-errors--how-to-resolve-them).

`RemoteCluster.status.conditions` keeps a full history, not just the latest state — useful for
seeing exactly what happened across the resource's lifetime, not only its current status.

---

## 9. Operations

### 9.1 Health checks

```bash
kubectl get pods -n remote-cluster-provisioner-system
kubectl describe pod -n remote-cluster-provisioner-system \
  -l control-plane=controller-manager
```

The liveness/readiness probes only confirm the controller process itself is alive — not that any
particular SSH/AWS/VPN operation is succeeding. For that, check the resource's own
`status`/`conditions` and logs (see [§7](#7-logs--troubleshooting)).

### 9.2 Restart

```bash
kubectl rollout restart deployment/remote-cluster-provisioner-controller-manager \
  -n remote-cluster-provisioner-system
```

In-flight provisioning work resumes from where it left off after a restart rather than starting
over — see [§8.1](#81-remotecluster-createupdatedelete)/[§8.2](#82-nodeprovision-createupdatedelete).

### 9.3 Upgrade

```bash
make deploy IMG=<registry>/remote-cluster-provisioner:<new-tag>
```

Point `IMG` at whichever new pre-built image you've been given. If the new version adds new CRD
fields, re-run `make install` first so the CRDs are up to date before the new controller version
starts.

### 9.4 Uninstall

```bash
# Remove the controller and its permissions/namespace
make undeploy

# Remove the CRDs (only after — see the warning below)
make uninstall
```

> **Before removing anything**, delete any live `RemoteCluster`/`NodeProvision` resources first
> (`kubectl delete remotecluster --all`, `kubectl delete nodeprovision --all`) and wait for them to
> finish deleting, so nodes get reset and removed from the VPN properly. Removing the CRDs while
> resources still exist skips that cleanup — you'd be left with nodes still joined to the cluster
> and still registered on the VPN.

### 9.5 Inspecting status across your fleet

```bash
# All RemoteClusters and their current phase
kubectl get remotecluster -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,CLUSTER:.spec.clusterName

# All NodeProvisions on a remote cluster
kubectl get nodeprovision -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,PROVIDER:.spec.provider,IP:.status.ipAddress
```

### 9.6 Monitoring

Day-to-day observability is status/condition- and log-driven (see [§7](#7-logs--troubleshooting)
and [§9.5](#95-inspecting-status-across-your-fleet)) rather than dashboard-driven — there isn't a
bundled dashboard today. If your platform team wants Prometheus metrics, ask them to enable the
metrics endpoint on the controller Deployment.

---

## 10. Reference

### 10.1 `RemoteCluster`

**Spec:**

| Field | Type | Notes |
|---|---|---|
| `clusterName` | string | Shared across every node (control-plane + workers) of one logical cluster |
| `host` | string | LAN/public IP or hostname of the target node |
| `userFacingIP` | string | Optional IPv4 address advertised through an external HTTPS proxy; distinct from the node address in `host` |
| `port` | string | SSH port (e.g. `"22"`) |
| `user` | string | SSH username |
| `nodeInfo.nodeType` | string | `control-plane` \| `worker` |
| `nodeInfo.hardwareType` | string | `cpu` \| `gpu` |
| `nodeInfo.softwareConfig.kubernetesVersion` | string | e.g. `v1.34.2` |
| `nodeInfo.softwareConfig.imagePrepulls[]` | `{image, nodeTarget}` | `nodeTarget` is `gpu` or `all` (default `all`) |
| `nodeInfo.softwareConfig.imagePullSecretRef` | secret ref | optional |
| `nodeInfo.softwareConfig.insecureRegistries[]` | string | optional; registries (`host[:port]`) reached over plain HTTP / untrusted TLS. `imagePrepulls` hosts are also marked insecure (see [§5.2](#52-nodeprovisionnetconfig--shared-cluster-settings)) |
| `nodeInfo.softwareConfig.cnlabRuntime` | object | optional; sensible defaults if omitted |
| `nodeInfo.softwareConfig.platformVariables[]` | `{key, value}` | optional; passed through to the GitOps platform stack |
| `auth.sshPrivateKeySecretRef` / `auth.passwordSecretRef` | secret ref | exactly one; auto-detects key vs. password auth |
| `vpnConfig.ip` | string | this node's VPN IP; preferred over `host` once set |
| `vpnConfig.vpnServerPublicIP` / `vpnServerSSHPort` / `vpnServerSSHUsername` | string | VPN server SSH connection details |
| `vpnConfig.vpnSshCredentialsRef` | secret ref | Secret with the VPN server's SSH credential |
| `disableVPN` | bool | default `false`; run the whole cluster without WireGuard (see [§5.1](#51-remotecluster--createmanage-a-cluster-from-the-management-cluster)); set it on the control-plane, workers inherit it. `vpnConfig` is ignored when `true` |
| `sshJumpHost` | object | SSH bastion the controller tunnels through when `host` is not directly reachable (OpenSSH `ProxyJump`): `host` (required), `port` (default `"22"`), `user` (default `spec.user`), `auth` (same shape as `spec.auth`; default `spec.auth`). `host`/`port` are then the node's address **as the jump host sees it**. Used whenever `spec.host` is dialled (always with `disableVPN`; with the VPN only while `vpnConfig.ip` is empty). A controller-owned copy `<name>-controller-jump-auth` of the jump Secret is kept for teardown. Example: `config/samples/infra_v1_remotecluster_jumphost.yaml` |
| `gitConfig.enable` | string | `"true"`/`"false"` — gates GitOps platform deployment |
| `gitConfig.gitServer` / `gitUsername` / `upstreamPlatformRepo` / `packageRevision` | string | GitOps source details |

**Status:**

| Field | Meaning |
|---|---|
| `phase` | `Provisioning` → `Ready` → `Failed` |
| `message` | Human-readable status, includes retry count on failure |
| `conditions[]` | Full history of status changes, most recent last |
| `joinCommand` | Cached join command, used when adding workers |
| `provisionRetryCount` | Consecutive provisioning failures; resets to 0 on `Ready` |
| `cnlabSyncRetryCount` | Consecutive registry-credential sync failures |

### 10.2 `NodeProvision`

**Spec:**

| Field | Type | Notes |
|---|---|---|
| `provider` | string | `OnPrem` \| `AWS` \| `GCP` (`Azure` is not implemented yet) |
| `clusterName` | string | which `NodeProvisionNetConfig` (`spec.clusterName` equal) the node uses. Optional only while the namespace has exactly one NetConfig; required (no guessing) when it has several |
| `role` | string | always `worker` in practice |
| `hardwareType` | string | `gpu`/`cpu` (or empty) — filters which images get pre-pulled |
| `nodeLabel` | string | drives AWS default instance-type resolution (`cpu`→`t3.xlarge`, `gpu`→`p3.2xlarge`) |
| `region` | string | AWS region, or GCP region (optional when `gcpConfig.zone` is set) |
| `instanceType` | string | overrides the `nodeLabel` lookup; the GCE machine type for GCP |
| `hostname` / `ipAddress` | string | on-prem target; `ipAddress` takes priority if both set |
| `sshPort` | int | default `22` |
| `sshUsernameOverride` | string | |
| `credentialsRef` | secret ref | key auto-detected if omitted |
| `sshJumpHost` | object | OnPrem only. SSH bastion the controller tunnels through when the node is not directly reachable (OpenSSH `ProxyJump`): `host` (required), `port` (default `22`), `user` (default: the node's SSH user), `credentialsRef` (default: the node's `credentialsRef`; same namespace rule). `ipAddress`/`hostname` and `sshPort` are then the node's address **as the jump host sees it**. Used for validation, provisioning and the reset on delete; once the node has a VPN IP it is reached over the VPN directly. Host keys (with `SSH_KNOWN_HOSTS_FILE`) are checked per hop: the jump under `[host]:port`, the node under its spec address. Example: `config/samples/ml_v1alpha1_nodeprovision_jumphost.yaml` |
| `disableVPN` | bool | default `false`; join the node without WireGuard. Normally **inherited** from the cluster (`RemoteCluster` control-plane → `NodeProvisionNetConfig` → `NodeProvision`); setting `true` against a VPN cluster fails the provision. Set at creation; not changeable afterwards (see [§5.3](#53-nodeprovision--add-a-node-from-the-remote-cluster), [§7.5](#75-operational-notes)) |
| `awsConfig` | object | `vpcId`, `subnetId`, `securityGroupIds[]`, `disablePublicIp`, `amiName`, `amiOwners[]`, `rootSnapshotId`, `skipControlPlaneVpcCheck`, `ami`, `keyPairName`, `iamInstanceProfile`, `tags{}`, `rootVolumeSizeGB` — all auto-resolved if omitted |
| `gcpConfig` | object | `projectId`, `zone`, `zoneFallback`, `network`, `subnetwork`, `sourceImage` / `imageFamily` / `imageProject` / `sourceSnapshot`, `bootDiskSizeGB`, `bootDiskType`, `labels{}`, `networkTags[]`, `serviceAccountEmail`, `serviceAccountScopes[]`, `accelerator{type,count}`, `spot`, `disableExternalIP`, `firewallSourceRanges[]` — all optional, auto-resolved if omitted (see [§5.4](#54-nodeprovision-on-google-cloud-gcp)) |

**Status:**

| Field | Meaning |
|---|---|
| `phase` | `Pending`, `Validating`, `Provisioning`, `CreatingInstance` and `WaitingForInstance` (AWS, GCP), `ConfiguringVPN` (skipped when the VPN is disabled), `Bootstrapping`, `Joining`, `RegisteringNode`, `VerifyingHealth`, `PrePullingImages`, `Ready`, `Failed`, `Deleting`; the order differs by provider — see [§2.3](#23-nodeprovision-what-happens-phase-by-phase) |
| `message` | Human-readable status |
| `instanceId` / `hostname` / `ipAddress` | Identity (`instanceId` is the instance name on GCP) |
| `zone` / `exhaustedZones[]` | GCP only: the zone the instance landed in (can differ from `gcpConfig.zone` after a zone fallback); the zones found without capacity during the current pass (cleared when a new pass starts) |
| `publicIp` / `privateIp` | AWS and GCP (the instance's external / internal address) |
| `vpnIp` | VPN IP allocated for this node |
| `progress` | 0–100 |
| `nodeName` | Kubernetes node name once registered |
| `runtimeCredentialsHash` | Fingerprint of last-synced registry credentials |
| `provisionRetryCount` | Consecutive failures; resets to 0 on `Ready` |

### 10.3 `NodeProvisionNetConfig`

**Spec:**

| Field | Type | Notes |
|---|---|---|
| `clusterName` | string | the cluster this config belongs to; selected by `NodeProvision.spec.clusterName`. Must be unique among the NetConfigs of a namespace when several clusters share it |
| `disableVPN` | bool | default `false`; marks the whole cluster as running without WireGuard. Published by the control-plane `RemoteCluster`; inherited by every `NodeProvision`; `vpnRange`/`vpnServerPublicConfig` are then unused |
| `vpnRange` | string | CIDR, e.g. `10.9.0.0/24` (only when `disableVPN` is `false`) |
| `vpnServerPublicConfig.publicIP` | string | only used when `disableVPN` is `false` |
| `vpnServerPublicConfig.sshPort` / `sshUsername` | string | defaults `22` / `ubuntu` |
| `vpnServerPublicConfig.vpnPort` | string | default `51820` |
| `vpnServerPublicConfig.vpnSshCredentialsRef` | secret ref | |
| `softwareConfig.kubernetesVersion` | string | |
| `softwareConfig.imagePrepulls[]` | `{image, nodeTarget}` | |
| `softwareConfig.imagePullSecretRef` | secret ref | |
| `softwareConfig.insecureRegistries[]` | string | registries (`host[:port]`) served over plain HTTP / untrusted TLS; merged with the `imagePrepulls` hosts (see [§5.2](#52-nodeprovisionnetconfig--shared-cluster-settings)) |
| `softwareConfig.cnlabRuntime` | object | same shape/defaults as `RemoteCluster`'s |

**Status:**

| Field | Meaning |
|---|---|
| `usedIPAddresses[]` | VPN IPs already allocated in this cluster |
| `clusterJoinCommand` | Join command for workers |
| `joinTokenRefreshedAt` | Last token refresh timestamp |
| `vpnPeers[]` | `{nodeName, publicKey, vpnIP}` |
| `kubeconfig` | Base64 admin kubeconfig for this cluster |

> **Not fields of this resource** (older examples showed them; the API server rejects them):
> `softwareConfig.nvidiaDriverVersion`, `softwareConfig.nvidiaContainerToolkitVersion`,
> `softwareConfig.k8sDevicePluginVersion`.

### 10.4 Common `kubectl` commands

| Command | Effect |
|---|---|
| `kubectl get remotecluster -w` | Watch a cluster's provisioning progress |
| `kubectl get nodeprovision -w` | Watch a node's provisioning progress |
| `kubectl patch remotecluster <name> --subresource=status --type=merge -p '{"status":{"provisionRetryCount":0}}'` | Reset a stuck `RemoteCluster` after fixing the underlying issue |
| `kubectl patch remotecluster <name> --subresource=status --type=merge -p '{"status":{"cnlabSyncRetryCount":0}}'` | Reset a stuck registry-credential sync |
| `kubectl patch nodeprovision <name> --subresource=status --type=merge -p '{"status":{"provisionRetryCount":0}}'` | Reset a stuck `NodeProvision` |
| `kubectl delete remotecluster <name>` | Tear a node/cluster back down cleanly |
| `kubectl delete nodeprovision <name>` | Remove a node cleanly |

### 10.5 Install/upgrade commands

| Command | Effect |
|---|---|
| `make install` / `make uninstall` | Apply/remove the CRDs |
| `make deploy IMG=<image>` / `make undeploy` | Apply/remove the controller (pointing at an already-built image) |

### 10.6 Where to find example manifests

| Path | Contents |
|---|---|
| `config/samples/` | Example `RemoteCluster`/`NodeProvision`/`NodeProvisionNetConfig` resources — see [§6](#6-examples) and the table below |
| `config/samples/infra_v1_remotecluster_vpn.yaml` | Complete cluster **with** WireGuard: CPU control-plane, GPU worker, CPU worker, their Secrets, `insecureRegistries`, `imagePrepulls`, `cnlabRuntime` |
| `config/samples/infra_v1_remotecluster_novpn.yaml` | Complete cluster **without** a VPN (`disableVPN: true`): a GPU control-plane that also runs GPU workloads, a GPU worker and a CPU worker |
| `config/samples/infra_v1_remotecluster.yaml` | Minimal VPN-less control-plane (the quick-start sample) |
| `config/samples/infra_v1_remotecluster_cnlab_runtime.yaml` | Fully annotated control-plane + worker with `platformVariables` and GitOps (contains example credentials — replace them) |
| `config/samples/ml_v1alpha1_nodeprovision*.yaml` | `NodeProvision` samples for on-prem, AWS and GCP (set `spec.clusterName` when a namespace holds more than one cluster) |
| `docs/wireguard-setup-bundle/WIREGUARD_SETUP.md` | WireGuard VPN server/client setup guide |
| `README.md` | Top-level project overview |

### 10.7 Useful links

- Project README: [`../README.md`](../README.md)
- WireGuard setup guide: [`wireguard-setup-bundle/WIREGUARD_SETUP.md`](wireguard-setup-bundle/WIREGUARD_SETUP.md)
- Nephio/Porch documentation (for GitOps-based platform deployment): https://docs.nephio.org/

---

*This guide covers day-to-day use of the controllers — creating and managing clusters and nodes.
It intentionally leaves out anything about building the controller image or its source code.*
