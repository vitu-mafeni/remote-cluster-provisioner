# Installing the platform on the Hallym DGX without disturbing its users

This is the runbook for provisioning the Hallym DGX H200 with `RemoteCluster` `spec.safety.mode: PreserveExisting`.
The host keeps running its users' Docker containers, GPU jobs, firewall and NVIDIA stack while Kubernetes and the
platform are installed next to them. Background and field reference: [`controllers-user-guide.md`](controllers-user-guide.md)
(section "spec.safety"). The rehearsal harness that proved the steps below: [`../hack/rehearsal/README.md`](../hack/rehearsal/README.md).

**What was proven, and where.** Everything here was rehearsed end to end on a throw-away GCP VM made to look like the
host (`hack/rehearsal/hallym-node.sh`, two real T4s, Docker with six job containers, default-deny ufw, k3s leftovers,
the NVIDIA toolkit): install, the safe GPU Operator, DCGM, Cilium under the managed firewall, Volcano and the vGPU
plugin through Flux, and the teardown; Docker, its bridges, published ports, the firewall and a real CUDA job were
identical or unaffected throughout. **What was not proven:** Porch (see section 2.6), the real hardware (H200s,
NVSwitch, Fabric Manager, InfiniBand), and the platform's own application packages. Read section 9 before the window.

---

## 1. The decisions you need first

| Decision | Why |
|---|---|
| The install window (the users' jobs run until 2027-01-31) | The install is not expected to interrupt them (about 15 minutes of provisioning in the rehearsal), but pick a quiet time and be there. |
| Which GPUs the platform may use (`gpuAllowList`) | Only idle GPUs can be listed. Everything else stays the users'. |
| Whether the users are told | While the platform is up, `kubectl`, a Cilium agent, a firewall rule set and a changed `rp_filter` exist on their machine (section 6.3). |
| Who may expose more GPUs later | Exposing is a separate, deliberate step (section 7). |

---

## 2. Before you install

### 2.1 On the Hallym host (read-only commands)

Run as a sudo user; nothing here changes the host. Every item is something the operator's preflight also checks, but find
out now rather than during the window.

```bash
# who/what: OS, user, passwordless sudo (the operator runs sudo without a password)
. /etc/os-release; echo "$PRETTY_NAME"; sudo -n true && echo "passwordless sudo: ok"

# hostname must be a valid node name (no upper case)
hostname

# no Kubernetes yet: all three must say inactive/absent
systemctl is-active kubelet crio k3s rke2-server 2>&1; ls /etc/kubernetes 2>&1 | head -3

# ports Kubernetes needs must be free (nothing listed = good)
sudo ss -ltnH '( sport = :6443 or sport = :10250 or sport = :2379 or sport = :2380 or sport = :10257 or sport = :10259 )'

# pod (10.244.0.0/16) and service (10.96.0.0/12) ranges must not overlap a host route or address
ip -4 route; ip -4 -br addr

# disk: at least 15% free where /var/lib lives
df -h /var/lib

# GPUs: pick the allow-list. Each UUID must have no compute process.
nvidia-smi -L
nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_memory --format=csv

# the NVIDIA toolkit directory: the safe runtime-handler step needs this file; if the directory exists
# WITHOUT it, the install refuses on purpose (it never writes into that directory)
ls -l /usr/local/nvidia/toolkit/nvidia-container-runtime.legacy

# runc: who owns it (Docker's containerd.io is expected: that is why runtimeExcludePaths lists it)
dpkg -S /usr/bin/runc

# the k3s kubectl leftover shadows the kubeadm one: see 2.2
readlink -f "$(command -v kubectl)"; ls -l /usr/local/bin/kubectl

# the Addons phase clones into /tmp and runs `rm -rf` on these two paths first: they must not exist
ls -d /tmp/catalog /tmp/remote-cluster-provisioner 2>&1

# the firewall you are protecting
sudo ufw status verbose; sudo ufw status numbered
```

### 2.2 The k3s `kubectl` leftover

If `/usr/local/bin/kubectl` is k3s's embedded kubectl (it prints `Unable to read /etc/rancher/k3s/k3s.yaml`), it shadows
the `kubectl` the install adds, defaults to a kubeconfig that does not exist and ignores `~/.kube/config`. The preflight
blocks with `kubectl-shadowed` (nothing is changed) until you move it. Do it before the window:

```bash
sudo mv /usr/local/bin/kubectl /usr/local/bin/kubectl.k3s
```

This changes what `kubectl` means for anyone on that host who uses the k3s one; tell them. Teardown does not move it back.

### 2.3 Network access from the node

The rehearsal node reached these hosts; confirm the same from Hallym's network (a campus proxy or egress filter will
break the install halfway otherwise): `github.com`, `raw.githubusercontent.com`, `objects.githubusercontent.com` (Cilium CLI,
the platform's git repositories, the vGPU plugin chart), `ghcr.io` (runtime package, Flux), `docker.io` / `registry-1.docker.io`,
`quay.io` (Cilium), `registry.k8s.io`, `nvcr.io` and `helm.ngc.nvidia.com` (GPU Operator), `volcano-sh.github.io` (Volcano),
the Ubuntu and Kubernetes apt mirrors (`archive.ubuntu.com`, `pkgs.k8s.io`).

```bash
for h in github.com raw.githubusercontent.com ghcr.io registry-1.docker.io quay.io registry.k8s.io nvcr.io helm.ngc.nvidia.com volcano-sh.github.io pkgs.k8s.io; do
  printf '%-32s' $h; curl -sS -o /dev/null -m 8 -w '%{http_code}\n' https://$h/ || true; done
```

### 2.4 Capture the host before you start

So that "undisturbed" is something you can diff, not something you believe. Run it now and again after the install
(section 6.2); keep both files.

```bash
cap() { { echo "## date"; date -Is
  echo "## containers (start time, restarts)"; sudo docker inspect -f '{{.Name}} {{.State.StartedAt}} {{.RestartCount}}' $(sudo docker ps -aq) | sort
  echo "## published ports"; sudo docker ps --format '{{.Names}} {{.Ports}}' | sort
  echo "## docker networks and bridges"; sudo docker network ls --format '{{.Name}} {{.Driver}}' | sort; ip -br link show type bridge | awk '{print $1}' | sort
  echo "## listeners"; sudo ss -ltnuH | awk '{print $1, $5}' | sort
  echo "## ufw"; sudo ufw status numbered
  echo "## iptables"; sudo iptables-save | sed -E 's/ \[[0-9]+:[0-9]+\]$//' | grep -E '^(:|-A )' | sort
  echo "## sysctl"; sysctl net.ipv4.conf.all.rp_filter net.ipv4.ip_forward 2>&1
  echo "## running services"; systemctl list-units --type=service --state=running --no-legend | awk '{print $1}' | sort
  echo "## gpus"; nvidia-smi -L; nvidia-smi --query-compute-apps=pid,gpu_uuid,used_memory --format=csv
  echo "## protected files"; sudo sha256sum /etc/docker/daemon.json /etc/containerd/config.toml /etc/nvidia-container-runtime/config.toml /usr/local/nvidia/toolkit/* /etc/ssh/sshd_config /etc/ufw/*.rules 2>/dev/null
  echo "## modules"; lsmod | awk 'NR>1{print $1}' | sort; } > "$1"; }
cap ~/hallym-before.txt
```

If you have the audit script you used for the first audit, run it too and keep its output.

**Measure what the host's users really use, as a peak, for a week before the window.** The platform's account limit (section 7a) needs the CPU and memory
to keep for them, and one audit snapshot is not a peak. This only reads `/proc`, `free` and `nvidia-smi` and writes one line a minute (run it in `tmux`):

```bash
out=~/hallym-load.csv; echo "time,load1,cpu_busy_pct,mem_used_gib,gpu_mem_used_gib" > "$out"
while true; do
  load=$(cut -d' ' -f1 /proc/loadavg)
  idle=$(vmstat 5 2 | tail -1 | awk '{print $15}')
  used=$(free -m | awk '/^Mem:/{printf "%.0f", $3/1024}')
  gpu=$(nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits | awk '{s+=$1} END{printf "%.0f", s/1024}')
  echo "$(date -Is),$load,$((100-idle)),$used,$gpu" >> "$out"; sleep 55
done

# a week later: the 99th percentile of CPU use (%) and memory in use (GiB)
for c in 3 4; do awk -F, -v c=$c 'NR>1{print $c}' ~/hallym-load.csv | sort -n | awk -v c=$c '{a[NR]=$1} END{printf "column %d p99: %s\n", c, a[int(NR*0.99)]}'; done
```

Keep for them: `ACCOUNT_RESERVED_CPU_CORES` = p99 CPU use x 224 / 100 (rounded up), `ACCOUNT_RESERVED_MEMORY_GI` = p99 memory in use x 1.2. The allow-list must
name GPUs that are idle at all hours, not only at the audit: also append `nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name --format=csv,noheader` to a second file each minute and list the GPUs that never appear in it.

### 2.5 On the management cluster

1. **The CRD and the operator must both know `spec.safety`.** If the API server's CRD lacks the field, it silently drops
   `spec.safety` and an operator that does not know it provisions in **Standard** mode, which stops and resets things
   on the host. Apply the new CRD and run the new operator build first, then check:

   ```bash
   kubectl get crd remoteclusters.infra.dcn.ssu.ac.kr -o jsonpath='{.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.safety.properties.mode.enum}'; echo
   # expect: ["Standard","PreserveExisting"]
   ```

   Prefer a separate management cluster or namespace for this install. If it shares the one that manages other clusters,
   upgrade the operator and CRD first and confirm the other RemoteClusters still reconcile. The new build leaves
   `Standard` clusters as they were with one exception: a new GPU control-plane node with the Volcano scheduler now also
   gets the `nvidia-legacy` CRI-O handler (it only got the CDI config before).
2. **Secrets.** The SSH key (or password) and the registry credentials (sample file, section 3). The token needs
   `read:packages`; use a fresh one, not one that has been pasted into a chat.
3. **Porch / Nephio.** The `gitConfig` values must be the same ones your other RemoteClusters use.
4. **Check the function image can be pulled from where Porch runs** (next section).

### 2.6 The one thing the rehearsal could not prove: Porch running the safe-values functions

In PreserveExisting mode the operator adds two KRM `starlark` functions to PackageVariant pipelines
(`ghcr.io/kptdev/krm-functions-catalog/starlark:v0.5.0`):

- `gpu-operator-variant`: forces the GPU Operator's driver, container toolkit, device plugin, MIG manager and DCGM
  **off** and runs its pods under the `nvidia-legacy` runtime class.
- `volcano-vgpu-device-plugin-variant`: restricts the vGPU plugin to `gpuAllowList` and takes it out of privileged mode.

The rehearsal ran these functions in Docker against the real HelmReleases and delivered the result with Flux, but it
had no Porch. **If Porch cannot pull or run the function, the GPU Operator would be deployed with its chart defaults (driver
and toolkit on) on a host that has its own.** The policy `approval.nephio.org/policy: initial` approves the first
revision automatically, so there may be no moment to look. Reduce the risk before the window:

```bash
# 1. the image is pullable from the network Porch runs in
docker pull ghcr.io/kptdev/krm-functions-catalog/starlark:v0.5.0

# 2. cautious first pass: add this to spec.safety so the GPU Operator is NOT created, check everything else,
#    then create gpu-operator-variant by hand and read its rendered HelmRelease before it is applied
skipPackageVariants: ["gpu-operator-variant"]
```

After the PackageVariants exist, confirm the functions are in the pipelines and that the rendered HelmRelease carries them
(section 6.4). If `driver.enabled` is not `false`, stop and suspend the GPU Operator HelmRelease at once:
`kubectl -n gpu-operator patch helmrelease gpu-operator --type=merge -p '{"spec":{"suspend":true}}'`.

### 2.7 Rehearse again if anything differs

If Hallym differs from the rehearsal VM in a way that matters (another OS release, another firewall policy, a proxy),
reproduce it first: section 8 and `hack/rehearsal/README.md`.

---

## 3. The RemoteCluster

The sample is [`../config/samples/hallym_remotecluster.yaml`](../config/samples/hallym_remotecluster.yaml): it holds the
RemoteCluster and both Secrets with `CHANGE_ME` placeholders (a test checks that it still matches the API). The
RemoteCluster, annotated:

```yaml
apiVersion: infra.dcn.ssu.ac.kr/v1
kind: RemoteCluster
metadata: {name: hallym-dgx, namespace: default}
spec:
  clusterName: "hallym-dgx"
  host: "192.0.2.10"            # an address bound on the node
  port: "22"
  user: "ubuntu"                # needs passwordless sudo
  disableVPN: true              # required by PreserveExisting
  nodeInfo:
    nodeType: "control-plane"   # single node: control plane + GPU worker
    hardwareType: "gpu"
    softwareConfig:
      kubernetesVersion: "v1.34.2"
      schedulerType: "volcano"
      cnlabRuntime: {version: "1.0.3", osVariant: auto, credentialsRef: {name: cnlab-runtime-registry, namespace: default}}
  auth: {sshPrivateKeySecretRef: {name: hallym-dgx-ssh, key: ssh-privatekey}}
  gitConfig: {enable: "true", gitServer: "https://CHANGE_ME.example.org", gitUsername: "CHANGE_ME", upstreamPlatformRepo: "CHANGE_ME", packageRevision: "CHANGE_ME"}
  safety:
    mode: PreserveExisting
    gpuAllowList: ["GPU-...", "GPU-..."]     # idle GPUs only; the rest stay the users'
    runtimeExcludePaths: ["/usr/bin/runc"]  # Docker's containerd.io owns it
    firewall: {manage: true}                # ufw is default-deny: pods need rules; only ADDED, tagged cnlab-provisioner
```

Create the Secrets with kubectl rather than from a file:

```bash
kubectl -n default create secret generic hallym-dgx-ssh --from-file=ssh-privatekey=$HOME/.ssh/id_ed25519
kubectl -n default create secret generic cnlab-runtime-registry --from-literal=username=<github user> --from-file=token=<file with the token>
```

---

## 4. Applying it

1. **Fail closed.** Before the operator can act, prove the API server kept `spec.safety`:

   ```bash
   kubectl apply --dry-run=server -f hallym_remotecluster.yaml -o jsonpath='{.spec.safety.mode}'; echo   # must print PreserveExisting
   ```

   If it prints nothing, stop: the CRD on this cluster is old (section 2.5).
2. `kubectl apply -f hallym_remotecluster.yaml`, then confirm `kubectl get remotecluster hallym-dgx -o jsonpath='{.spec.safety.mode}'`.
3. Watch it: `kubectl get remotecluster hallym-dgx -w -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,MSG:.status.message`.

**What you will see.** The preflight runs first and changes nothing. A blocking finding makes the phase `Failed` with reason
`SafetyBlocked` and a message listing the codes (`kubectl-shadowed`, `runtime-runc-collision`, `gpu-allowlist-busy`, ...);
it does not consume the retry budget and is re-run every minute, so fixing the cause is enough, no re-apply needed.
Then the phases run (about 15 minutes in the rehearsal). `RemoteCluster` becomes `Ready`. After each phase the host is compared
with the baseline taken in the first one.

**If it halts.** `EnvironmentDrift` and the annotation `infra.dcn.ssu.ac.kr/safety-halt` mean something protected changed
(a restarted service, a changed file). Provisioning stops and the operator touches nothing more. Look at the host and
the operator log, then `kubectl annotate remotecluster hallym-dgx infra.dcn.ssu.ac.kr/safety-halt-` to continue. `SafetyRefused`
(for example `SAFETY-REFUSED: /usr/local/nvidia/toolkit exists but has no nvidia-container-runtime.legacy`) leaves the host
intact and needs a human decision.

---

## 5. Using `kubectl` on the node

After the install the kubeadm `kubectl` is `/usr/bin/kubectl`. As the ssh user the operator has set up `~/.kube/config`;
as root use the admin config. If bash says `No such file or directory` for `/usr/local/bin/kubectl`, run `hash -r`.

```bash
export KUBECONFIG=/etc/kubernetes/admin.conf          # root; or: sudo -E /usr/bin/kubectl ...
kubectl get nodes -o wide
kubectl get pods -A -o wide
kubectl get pods -A --field-selector=status.phase!=Running   # only the unhealthy ones
kubectl get pods -n gpu-operator                       # validator, GPU feature discovery, DCGM exporter
kubectl get pods -n volcano-system
kubectl get ds,pods -n kube-system -l name=volcano-device-plugin   # vGPU plugin: 0 until you label gpu=on
kubectl describe pod <name> -n <ns>                    # why a pod is Pending or crashing
kubectl logs <pod> -n <ns> [-c <container>] --tail=50
```

---

## 6. After the install

### 6.1 The cluster is healthy

```bash
kubectl get nodes                                  # Ready
kubectl -n kube-system get ds cilium               # 1/1
kubectl -n kube-system get deploy coredns cilium-operator
kubectl get pods -A --field-selector=status.phase!=Running
```

### 6.2 The host is undisturbed

```bash
cap ~/hallym-after.txt     # the function from section 2.4
diff <(grep -vE 'KUBE-|CILIUM|cnlab-provisioner' ~/hallym-before.txt) <(grep -vE 'KUBE-|CILIUM|cnlab-provisioner' ~/hallym-after.txt)
```

Expected differences while the platform runs: new listeners (6443, 10250, ...), new kernel modules (`ip_vs*`, `xt_*`, `br_netfilter`,
`overlay`), `net.ipv4.conf.all.rp_filter = 0`, the cluster's iptables lines, and a CRI-O/kubelet in the running services.
**Anything else is a finding**: especially a changed container start time or restart count, a missing Docker bridge or
published port, a changed file hash, another ufw rule, another compute process on the users' GPUs.

### 6.3 What the install adds to the host (and that you may want to tell people)

- Kubernetes (kubelet, CRI-O, the control plane), Cilium, kube-proxy (IPVS mode), Flux, Argo CD and the platform's packages.
- ufw rules tagged `cnlab-provisioner` (`sudo ufw status numbered | grep cnlab-provisioner`).
- **Cilium sets `net.ipv4.conf.all.rp_filter` to 0 and writes `/etc/sysctl.d/99-zzz-override_cilium.conf`** while it runs
  (reverse-path filtering off host-wide). The ledger recorded the original value and the teardown restores it. If that
  is unacceptable to the host's security policy, decide before the window.
- The GPU Operator's node feature discovery, GPU feature discovery and DCGM exporter. No driver, container toolkit,
  device plugin or MIG manager. Check 6.4.

### 6.4 The GPUs are not touched, and the GPU Operator is safe

```bash
kubectl get nodes --show-labels | tr ',' '\n' | grep -E 'gpu|hardware-type'     # NO gpu=on; gpu-exposure=pending
kubectl get node -o jsonpath='{.items[0].metadata.annotations.infra\.dcn\.ssu\.ac\.kr/gpu-allowlist}'; echo   # your UUIDs
kubectl get pods -n gpu-operator                          # no nvidia-driver, nvidia-container-toolkit, device-plugin or mig-manager pods
kubectl -n gpu-operator get helmrelease gpu-operator -o jsonpath='{.spec.values}' | tr ',' '\n' | grep -A1 -E 'driver|toolkit|devicePlugin|migManager|runtimeClass'
nvidia-smi                                                # the users' processes, unchanged
```

DCGM (the exporter's pod IP is in `kubectl -n gpu-operator get pod -l app=nvidia-dcgm-exporter -o wide`):

```bash
curl -s http://<pod-ip>:9400/metrics | grep -E '^DCGM_FI_DEV_(GPU_UTIL|FB_USED|POWER_USAGE)\{' | sed -E 's/\{[^}]*(UUID="[^"]*")[^}]*\}/{\1}/'
# one line per metric per GPU of the host, the users' busy GPUs showing their real utilisation
```

The PackageVariant functions are in place (on the management cluster):

```bash
kubectl get packagevariant gpu-operator-variant -o jsonpath='{.spec.pipeline.mutators[*].image}'; echo
kubectl get packagevariant volcano-vgpu-device-plugin-variant -o jsonpath='{.spec.pipeline.mutators[*].configMap.name}'; echo   # preserve-existing-vgpu-allowlist
```

### 6.5 The platform while no GPU is exposed

Read [`controllers-user-guide.md`](controllers-user-guide.md) "What the platform does while `gpu=on` is withheld". In short: sign-in,
teams, storage, quotas and monitoring work; the platform lists **all** the host's GPUs (read from the GPU Operator's labels) as
free capacity, so GPU workspaces, jobs and deployments are accepted and then stay **Pending**; per-user GPU usage is empty; a node with
GPUs is not in the CPU pool, so on this single-node server CPU-only workspaces have no node either. Keep GPU profiles unpublished or tell
the users until the node is exposed.

---

## 7. Letting the platform use GPUs

Nothing is exposed by the install. Two separate switches decide it (full procedure and checks:
[`controllers-user-guide.md`](controllers-user-guide.md) "Exposing GPUs to the platform"):

- the allow-listed GPUs only: `kubectl label node <node> gpu=on infra.dcn.ssu.ac.kr/gpu-exposure=exposed --overwrite`;
- all GPUs: first delete the `preserve-existing-vgpu-allowlist` mutator from the vGPU PackageVariant (and approve the new
  revision), then label. Agree it with the users first; the platform's limits bind the platform's pods only.

Then check `volcano.sh/vgpu-number` in the node's allocatable resources (10 per exposed GPU).

---

## 7a. How many accounts the server can guarantee at once

Hallym wants as many accounts as possible. **No account is refused for lack of capacity**: an account that runs nothing costs nothing. What the
server can do is guarantee each account a minimum of CPU, memory and GPU memory **at the same time**. The platform computes that number, shows it
when an account is created, and beyond it the extra workloads **wait in the queue** until capacity is free (platform repository,
`docs/admin-guide/32-account-capacity.md`; Platform settings, scheduling group: `ACCOUNT_CAPACITY_ENABLED`, `ACCOUNT_MIN_VRAM_GB`,
`ACCOUNT_MIN_CPU_CORES`, `ACCOUNT_MIN_MEMORY_GI`, `ACCOUNT_RESERVE_PERCENT`, `ACCOUNT_RESERVED_CPU_CORES`, `ACCOUNT_RESERVED_MEMORY_GI`).
Training jobs, GPU workspaces and serving wait in the queue; a notebook GPU kernel waits up to 600 s, then the user starts it again.

The server (audit of 2026-11-27): 224 logical CPUs, 2.0 TiB memory, 8 x H200 of 140.4 GB (1,123 GB). With a 10% reserve the usable amounts are
201.6 CPUs, 1,800 GiB and 1,010.9 GB of GPU memory. Accounts that can all hold their minimum at once, by the minimum promised to each:

| Minimum GPU memory per account | 1 core + 8 GiB | 2 cores + 16 GiB | 4 cores + 32 GiB |
|---|---|---|---|
| 5 GB | 201 (CPU) | 100 (CPU) | 50 (CPU) |
| 8 GB | 126 (GPU memory) | 100 (CPU) | 50 (CPU) |
| 10 GB | 101 (GPU memory) | 100 (CPU) | 50 (CPU) |
| 16 GB | 63 (GPU memory) | 63 (GPU memory) | 50 (CPU) |
| 24 GB | 42 (GPU memory) | 42 (GPU memory) | 42 (GPU memory) |
| 47 GB (a third of a card) | 21 | 21 | 21 |
| 70 GB (half a card) | 14 | 14 | 14 |
| 140 GB (a whole card) | 7 | 7 | 7 |

So roughly **200 accounts** at the smallest promise (1 core, 5 GB or less; the 224 CPUs are the limit), **about 100** at 8 GB with 2 cores and 16 GiB, and
fewer as the GPU memory per account grows. **While the users who keep working on the server are still there the number is much smaller**, for two reasons: only the idle GPUs may be used
(the allow-list; the audit shows GPUs 2, 3 and 7 idle, the other five hold 276 GB of GPU memory, mostly two vLLM engines), and their processes keep CPU
and memory (the audit: 144 GiB in use, load average 2.8, 6 containers, 11 login sessions). With 3 idle GPUs and, as a starting reserve for them, 32 logical
CPUs and 256 GiB, the same promises give **47 accounts at 8 GB** (1 core + 8 GiB or 2 cores + 16 GiB), 94 at 4 GB (1 core), 84 at 4 GB with 2 cores, 37 at 10 GB, 23
at 16 GB; it is the three GPUs that limit, the CPU and memory kept for the others matter only where CPU is already the limit. That reserve is an
assumption: the audit is one snapshot, not a peak. Measure it first (section 2.4). Also remember that with the default `deviceSplitCount` of 10 at most 10 GPU workloads share a card (80 on eight),
whatever the number of accounts.

The platform's number follows the GPUs it may use: before the node is exposed (section 7) it counts the allow-listed cards, afterwards the cards the
vGPU plugin registered. `python scripts/account_capacity_table.py [--gpus 3 --reserved-cpu 24 --reserved-memory-gi 200 ...]` in the platform's `api`
directory prints the tables for other numbers.

---

## 8. Rehearsing, and reproducing the Hallym node

`hack/rehearsal/hallym-node.sh` turns a disposable Ubuntu 22.04 VM into the Hallym environment (Docker with six running jobs, the
three NVIDIA runtimes and CDI, a default-deny ufw with the audit's rule shape, k3s leftovers, host listeners, eight GPUs in `nvidia-smi`
of which your real ones are the idle ones) and proves afterwards that nothing was disturbed:

```bash
# on the VM, as a sudo user (or add --target user@ip --ssh-key FILE from a workstation)
./hack/rehearsal/hallym-node.sh check
./hack/rehearsal/hallym-node.sh setup        # reconfigures ufw and Docker: ONLY on a throw-away VM
./hack/rehearsal/hallym-node.sh verify       # exit 0 = the host is undisturbed since the baseline
```

For the full rehearsal (an isolated management cluster, the operator, the install, the GPU stages, the teardown and a real CUDA
job of the "users" running through all of it): `hack/rehearsal/rehearse.sh all --target user@ip --ssh-key FILE --manage-firewall --allow-gpus 1 --yes
--runtime-user <github user> --runtime-token-file <file>`; stages and options are in `hack/rehearsal/README.md`.

---

## 9. Taking it out, and what is still open

**Teardown.** `kubectl delete remotecluster hallym-dgx`. Only what the node's ledger lists is removed: the packages and files the
install added, its systemd units (including the `kubeconfig-refresh` timer), its ufw rules (by tag), Cilium's and kube-proxy's iptables chains,
rules, `ip rule`, BPF pins, cgroup mount and sysctl drop-in, and the Addons clones in `/tmp`; `rp_filter` is put back to the recorded value.
Rehearsed: the host was identical to the baseline afterwards. **Left on purpose:** kernel modules (unloading `br_netfilter` takes the `bridge`
module and every Docker bridge with it), kube-proxy's inert IPVS table entries, and what you did by hand (the renamed k3s `kubectl`,
`/usr/local/vgpu` if the vGPU plugin ran, the labels you set). Then run `cap` again and diff against `hallym-before.txt`.

**Open, not covered by the rehearsal:**

1. Porch running the functions (section 2.6) and approving later package revisions.
2. The real hardware: H200s, NVSwitch and Fabric Manager, InfiniBand, MIG. The rehearsal host had two T4s and a stub for the rest.
3. The platform's application packages (Keycloak, JupyterHub, quota-api, ...) and what they bind on the host (port 9100 conflicts with
   the host's node-exporter; the TLS hostname).
4. ufw rules and Docker exactly as on Hallym: they were reproduced from the audit, not copied from the machine.
5. A default-deny firewall other than the audit's, a proxy, or an OS other than Ubuntu 22.04.
6. The platform shows the host's GPUs as free capacity before any exposure (section 6.5): a platform-side change was proposed, not made.
7. The Addons phase runs `rm -rf /tmp/catalog /tmp/remote-cluster-provisioner` before cloning: the preflight does not block on those
   paths, so check them yourself (section 2.1).
