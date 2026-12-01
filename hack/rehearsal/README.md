# Rehearsing a PreserveExisting install

Two scripts, used together:

| Script | Where it runs | What it does |
|---|---|---|
| `simulate-hallym-host.sh` | **on the target server** (copied and run by `rehearse.sh`, or by hand) | turns a disposable machine into a stand-in for the Hallym DGX H200 (from its root audit of 2026-11-27), takes a baseline, and later proves nothing was disturbed |
| `rehearse.sh` | on the build host (needs `kind`, `docker`, `kubectl`, `go`, `ssh`) | runs the whole rehearsal end to end |

## Reproducing the Hallym node on its own

`hallym-node.sh` turns a disposable Ubuntu 22.04 VM into the Hallym environment (and proves afterwards that nothing was disturbed)
without the management cluster and the operator: `check`, `setup`, `snapshot`, `verify`, `report`, `restore`. Run it on the VM as a sudo
user, or from a workstation with `--target user@ip --ssh-key FILE` (it copies itself and `simulate-hallym-host.sh` over). `setup`
reconfigures ufw and Docker, so it asks you to type the host name (or pass `--yes`). It is what `rehearse.sh target-setup` does, minus the
rest of the rehearsal. The runbook for the real install is `docs/hallym-install.md`.

## One command

```bash
hack/rehearsal/rehearse.sh all --target ubuntu@<server-ip> --ssh-key ~/.ssh/<key>
```

Stages (each can be run alone: `up`, `target-setup`, `blocked-paths`, `install`, `checks`, `delete`, `down`):

1. **up** - an *isolated* management cluster (kind, its own kubeconfig in `~/.cnlab-rehearsal`), the CRDs of this
   working tree, a stub for Porch's `PackageVariant` CRD, and the **new operator built from this tree running as a
   local process** against it. The live management cluster is never touched: every `kubectl` goes through one wrapper
   that refuses anything but the local kind cluster, and the operator runs with `HOME` redirected so it cannot fall
   back to `~/.kube/config`.
2. **target-setup** - copies and runs the simulation on the target and takes the baseline. It **reconfigures the
   target**: ufw (reset to the Hallym rules), Docker (`daemon.json`, restart), sshd (extra port 20040), hostname,
   timezone, 11 accounts, a loop-mounted `/raid/workspace`, fake NVIDIA services and six job containers. Everything
   it changes is backed up first; you must type the target's address to continue (`--yes` skips).
3. **gpu-job-start** - a real CUDA program (`gpujob/burn.cu`, compiled on the target in the CUDA devel image) is started in
   Docker as one of the host owners' jobs on the target's *second* real GPU, the one outside the allow-list (`--allow-gpus 1`;
   skipped with one real GPU). It writes a heartbeat and its kernels per second. From here on every host check includes it,
   and `gpu-job-check` runs after the vGPU stage and after the teardown: same process (start time, restarts, PID) and no
   10 s window below 80% of its own baseline throughput. In run 16: worst window 91%, longest pause 1 s, through the
   install, the GPU Operator (its pods see all GPUs) and Volcano with the vGPU plugin.
4. **toolkit-refusal** - `/usr/local/nvidia/toolkit` exists WITHOUT `nvidia-container-runtime.legacy` (as a toolkit
   directory not made by the installer would be): the operator must refuse in the CRI-O phase (`SAFETY-REFUSED`), the
   directory must be exactly as it was, no placeholder or CRI-O handler may appear, and the teardown must restore the
   baseline.
5. **blocked-paths** - a busy GPU in the allow-list must be refused (`gpu-allowlist-busy`) before anything changes,
   and the host must still match the baseline afterwards.
6. **install** - the real RemoteCluster with the allow-list = the target's real GPUs. The first result must be a
   block by `kubectl-shadowed` (the imitated k3s `kubectl`); the script renames the leftover on the target and the
   operator carries on by itself within a minute. The host is verified every 2 minutes while it runs.
7. **checks** - `gpu-operator-variant` with its safe-values function, no node labelled `gpu=on`, the allow-list and
   `gpu-exposure=pending` recorded on the node, the host undisturbed.
8. **gpu-operator** - the safe-values function on the platform's HelmRelease, installed on the target; ClusterPolicy
   must become ready on the host's driver and toolkit.
9. **vgpu** - Volcano 1.15.3 and the vGPU device plugin as the platform ships them (`fixtures/volcano`, `fixtures/vgpu`;
   the chart at the pinned commit). Without `gpu=on` the plugin must run nowhere; with `gpu=on` and without the
   operator's allow-list function it exposes every GPU (the control); with the function it exposes only the allow-list
   (needs `--allow-gpus 1` on a host with two real GPUs): the slices, what `nvidia-smi` inside the plugin lists, a
   CUDA workload of the platform that lands on the allow-listed GPU and sees exactly one GPU, a second pod asking for GPU index 1
   (the host owners' GPU) that must get `invalid device ordinal`, a request for more GPUs than allowed that stays unscheduled, and the host
   undisturbed meanwhile.
10. **delete** - deleting the RemoteCluster must leave the host as the baseline (ledger-driven teardown).
11. **down** - stops the operator and deletes the kind cluster. `--keep` leaves the install in place.

Options: `--ssh-port`, `--k8s-version`, `--runtime-version` / `--runtime-os-variant` (the `cnlab-runtime` artifact),
`--timeout MIN`, `--manage-firewall` (let the operator add the ufw rules; opt-in), `--allow-gpus N` (how many of the
target's real GPUs go into the allow-list, default 2), `--no-kubectl-fix`, `--keep`, `--yes`.

### The target

An Ubuntu 22.04 server you can reconfigure, with internet access and an SSH user with passwordless sudo (the operator
runs `sudo` without a password); the address you give must be bound on the server. With real NVIDIA GPUs it runs in
**hybrid mode**: up to 3 real, *idle* GPUs play the idle GPUs 2, 3 and 7 of the Hallym host (what the platform may
use), the busy ones (0, 1, 4, 5, 6) are imitated in a `nvidia-smi` wrapper (it merges them with the real ones and
passes everything else to the real binary). Without a GPU all 8 are imitated. It refuses a machine that runs
Kubernetes, a DGX, busy GPUs, or Docker containers that are not part of the simulation.

Undo (best effort, from the backup in `/var/lib/cnlab-sim/backup`; reinstalling the OS is the sure way):

```bash
sudo CNLAB_SIM_CONFIRM=this-is-a-disposable-vm ./simulate-hallym-host.sh restore
```

## What the simulation imitates

Docker CE 27.5.1 / containerd 1.7.25 with the Hallym `daemon.json` (three NVIDIA runtimes, CDI, data-root on a
separate `/raid/workspace`), six job containers that write a heartbeat every second (so an interruption is
measurable), one container publishing 50050-50060, stopped containers and unused volumes (nothing may be pruned),
a default-deny ufw (incoming and routed) with the audit's rule shape and DOCKER-USER rules, fail2ban, host listeners on
25/3000/3306/5555/7474/7687/9090/9100, sshd on 22 and 20040, hostname `linux`, timezone Asia/Seoul, no swap,
systemd-timesyncd, unattended-upgrades, the 11 accounts, and the k3s leftovers (`/etc/rancher`, and a
`/usr/local/bin/kubectl` link to an imitated k3s that ignores `~/.kube/config`). `verify` checks containers and their
start times, the job heartbeats (no pause longer than 3 s), service PIDs, protected files, ufw/iptables, ports,
packages, fstab, exports, sysctls, hostname/timezone/swap and that no chrony was installed.

## The GPU Operator in PreserveExisting mode

The platform's `gpu-operator` HelmRelease (chart v26.3.3) sets only `ccManager`, `cdi`, `dcgm` and `dcgmExporter`; the
driver, container toolkit, device plugin and MIG manager keep the chart defaults (on). On a host that has its own
driver, its own NVIDIA container runtimes (Docker's `daemon.json` points at `/usr/local/nvidia/toolkit/...`) and running
GPU jobs, those four would reach into the host.

The operator therefore still creates `gpu-operator-variant`, and adds a `starlark` function to its pipeline that forces
`driver`, `toolkit`, `devicePlugin`, `migManager` and `dcgm` to `enabled: false` in whatever HelmRelease the package
ships (`safety.GPUOperatorSafeValuesSource`). Node feature discovery, GPU feature discovery and the DCGM exporter run;
GFD's `nvidia.com/gpu.present=true` label is what the rest of the platform keys on. No manual drop-in or values edit is
needed. The `gpu-operator` stage of this script runs that function (in docker, as kpt does) on the real HelmRelease
(`fixtures/gpu-operator/`) and installs the result on the target.

## The vGPU plugin in PreserveExisting mode

The plugin loads NVML and advertises every GPU it can see; its chart sets `NVIDIA_VISIBLE_DEVICES=all` and has no value for
it, and runs the containers privileged. Setting only the variable does not help: the rehearsal showed `nvidia-smi` inside
the plugin still listing both GPUs and the node advertising 20 slices, because a privileged container gets every device
node. The operator therefore adds a second `starlark` function to `volcano-vgpu-device-plugin-variant`
(`safety.VGPUPluginAllowListSource`) that appends a post-renderer entry setting the variable to the allow-list and
`privileged: false` for the plugin and the monitor. The `vgpu` stage checks the result on the target.

## Cilium, the managed firewall, DCGM and Flux

`network` (after the install, ufw default-deny incoming and routed, `--manage-firewall`): Cilium agent, operator and CoreDNS ready;
a pod reaches another pod, a Service, cluster DNS, the Kubernetes API and the internet; the host reaches a pod and a NodePort
(on the node address: kube-proxy runs in IPVS mode and does not serve NodePorts on 127.0.0.1); the ufw policy is unchanged and
every rule the provisioner added carries the tag; Docker's published port, a container's outbound traffic and a new container
work (`docker_net_check`, also before the install and after the teardown); the host is undisturbed with Cilium running.
`network-after` (after the teardown): no Cilium/flannel/CNI interface, no `CILIUM`/`KUBE-*` iptables chain or rule (IPv4 and
IPv6), no Cilium route, ip rule, sysctl drop-in or mount, `net.ipv4.conf.all.rp_filter` back at its value before the install
(recorded by `gpu-job-start`), no `kubeconfig-refresh` unit or file, no BPF pins. The `gpu-operator` stage also reads the DCGM
exporter's metrics: utilisation, memory and power of every GPU, and the host owners' busy GPU as busy. `flux` uses the Flux the
operator's Addons phase installs (helm and source controllers) to deliver Volcano and the vGPU plugin from the platform's own
HelmReleases, then rehearses "see all GPUs": delete the allow-list post-renderer from the HelmRelease (20 slices, both GPUs
registered), put it back (10 slices).

## What the simulation must not do to Docker

The simulation unloads `br_netfilter` to imitate a host where it is not loaded. `modprobe -r br_netfilter` also unloads the
`bridge` module it depends on, and that deletes every bridge device (docker0, br-*): the six job containers kept running (they
only write heartbeats) but had no network, and no new container could start (`adding interface ... to bridge docker0 failed`).
Nothing noticed, because the host check did not look at it. The simulation now unloads the module only when no bridge exists, and
`verify` compares the bridge devices with the baseline and starts a new container on the default bridge. The operator never
unloads kernel modules (it only loads `overlay` and `br_netfilter`), so this was the simulation's fault, not the install's.

## Limits of the imitation

It reproduces the interfaces the provisioner and the audit use (nvidia-smi output, units, files, ports, firewall
shape), not the hardware: the busy GPUs exist only in `nvidia-smi` (NVML consumers such as the device plugin see just
the real GPUs), there is no NVSwitch/Fabric Manager behaviour and no InfiniBand, and the runtime wrappers just call
`runc`. The kind management cluster has no Porch/Nephio: the platform's own packages (Keycloak, JupyterHub,
quota-api, ...) are **not** installed by this rehearsal; it covers the host-side install, the cluster base and the
PackageVariant selection. The first run of `setup` on a real server may need small fixes (it installs packages and
reconfigures ufw and sshd); all UUIDs, addresses and names are fake.

## Eight physical GPUs: five research jobs, three platform GPUs

Run this once on a dedicated, idle eight-GPU rehearsal worker. It requires a
working NVIDIA driver, Docker GPU runtime, eight physical cards with MIG
disabled, passwordless sudo, and `jq`. The workload uses CUDA 12.4 and requires
compute capability 7.5 or newer. Use `ssh -x` to avoid X11 listeners in host
preservation snapshots. Use the real GPU inventory and CDI spec for this run.

On the worker itself, `rehearse.sh real-gpu` runs the host stages directly.
It needs no `--target` or SSH key. The older `rehearse.sh all` drives a separate
simulator workflow and is not used for eight real GPUs. To reserve indices
0–4 for research, use:

```bash
./hack/rehearsal/rehearse.sh real-gpu inventory
./hack/rehearsal/rehearse.sh real-gpu start --indices 0 1 2 3 4
```

The script resolves the indices to stable UUIDs before starting the jobs.
Use the remaining UUIDs in `allowed.txt` for platform scheduling. If the
worker can access the rehearsal Kubernetes API, it can also run
`rehearse.sh real-gpu-cluster` with the same explicit context and arguments
used below.

### Start and baseline the five research jobs

1. On the worker, list the eight GPU UUIDs. Choose five explicitly and start
   the Docker workloads. If Docker's UUID-capable NVIDIA runtime uses a custom
   name, set `HALLYM_DOCKER_GPU_RUNTIME` to that name before starting.

   ```bash
   host_check=./hack/rehearsal/hallym-real-gpu-host.sh
   "$host_check" inventory
   "$host_check" start GPU-UUID1 GPU-UUID2 GPU-UUID3 GPU-UUID4 GPU-UUID5
   STATE="$HOME/.local/state/hallym-real-gpu"
   cat "$STATE/research.txt" "$STATE/allowed.txt"
   ```

   Startup waits for real CUDA heartbeats on all five cards. On failure it
   removes only the containers created by that attempt and retains diagnostics.
   The jobs run for up to 24 hours. Keep them running through the preservation
   checks.

2. Prepare the pilot worker's real `/etc/cdi/nvidia.yaml` using a system PATH
   that resolves `/usr/bin/nvidia-smi`. Publish the management CDI alias with
   the pilot GitOps repo's `scripts/prepare-gpu-operator-cdi.sh`. Do this before
   the baseline so Argo CD's PreSync Job can reuse an identical spec. Confirm
   `nvidia-ctk cdi list` contains every selected workload device and
   `management.nvidia.com/gpu=all`. Complete any intentional firewall or host
   preparation before taking the baseline.

   ```bash
   "$host_check" snapshot
   ```

### Join and enable Volcano for three GPUs

From the operator workstation, set the two Kubernetes contexts, the worker
name, and the path to the prepared worker manifest:

```bash
MANAGEMENT_CONTEXT='<management-kube-context>'
CONTEXT='<rehearsal-kube-context>'
WORKER='<worker-node-name>'
WORKER_MANIFEST='<worker-remotecluster.yaml>'
```

3. From the management cluster, join the worker using `PreserveExisting` and
   set `spec.safety.gpuAllowList` to the three UUIDs in `allowed.txt`. Keep the
   Volcano scheduling gate absent. Run `"$host_check" verify` on the worker
   after the join. Apply the worker manifest from the management context and
   wait for the worker to be ready in the rehearsal context:

   ```bash
   kubectl --context "$MANAGEMENT_CONTEXT" apply -f "$WORKER_MANIFEST"
   kubectl --context "$CONTEXT" wait --for=condition=Ready "node/$WORKER" --timeout=10m
   ```

   Investigate any preservation diff before continuing.

4. In the pilot GitOps repo, update the worker-specific manifests:

   | File | Value |
   | --- | --- |
   | `gpu-operator/prepare-management-cdi.yaml` | Set the PreSync Job's hostname selector to this worker. |
   | `volcano-vgpu-device-plugin/values.yaml` | Set the DaemonSet hostname selector to the worker's `kubernetes.io/hostname` label. Set `nodeConfig.configs[].name` to the Kubernetes node name and `filterdevices.uuid` to the five UUIDs in `research.txt`. Keep `cdi-cri`. |
   | `volcano-vgpu-device-plugin/helmrelease.yaml` | For both plugin containers, keep `privileged: false` and set `NVIDIA_VISIBLE_DEVICES` to the three explicit CDI names. Keep the system-only PATH on the plugin container. |

   Generate the exact comma-separated value for both containers:

   ```bash
   sed 's|^|nvidia.com/gpu=|' "$STATE/allowed.txt" | paste -sd, -
   ```

   Run a full Argo CD sync on the rehearsal application. Wait for the GPU
   Operator validator, GPU feature discovery, and DCGM exporter to become
   ready. Keep the Operator's driver, toolkit, and device plugin disabled.
   The management CDI device stays available to trusted monitoring pods.

5. Use a kubeconfig for the rehearsal cluster. Copy `inventory.txt`,
   `research.txt`, and `allowed.txt` from the worker if running elsewhere.
   Set `INVENTORY_DIR` to that local folder and `WORKER_STATE_DIR` to the actual
   absolute state path on the worker. The test Pod mounts the compiled
   CUDA workload from that remote path.

   ```bash
   cluster_check=./hack/rehearsal/hallym-real-gpu-cluster.sh
   INVENTORY_DIR='<local-directory-with-inventory-files>'
   WORKER_STATE_DIR='<absolute-state-directory-on-worker>'
   GATE=infra.dcn.ssu.ac.kr/cdi-allocation-test
   "$cluster_check" --check-config "$CONTEXT" "$WORKER" "$INVENTORY_DIR" "$WORKER_STATE_DIR"
   kubectl --context "$CONTEXT" label node "$WORKER" "$GATE=on" --overwrite
   "$cluster_check" "$CONTEXT" "$WORKER" "$INVENTORY_DIR" "$WORKER_STATE_DIR"
   ```

   Run `"$host_check" verify` again on the worker. The cluster test must show
   CUDA running on exactly three cards, rejection of a four-card request, and
   DCGM utilization series for all eight. If it fails, remove the scheduling
   gate and diagnose the failure before admitting workloads.

### Complete the rehearsal teardown

6. Wait for platform GPU pods to finish, remove the scheduling gate, and
   verify the Volcano DaemonSet has no pod on the worker. Follow the normal
   rehearsal teardown. If the plugin leaves its generated CDI file behind,
   archive and remove **only** that file after all platform GPU pods and the
   plugin have stopped. Then verify while the five research jobs still run:

   ```bash
   "$host_check" verify --after-teardown
   ```

   Preserve the original baseline and logs. Stop the five synthetic jobs
   with `"$host_check" stop` when the rehearsal is finished. For an all-GPU
   handover without tearing down Kubernetes, follow the next section instead.

### Hand all eight GPUs to Volcano after research finishes

1. Wait for the research owner to confirm training is complete and the jobs
   have exited. For the synthetic rehearsal only, use `"$host_check" stop`
   after the final continuity check. Run `"$host_check" check-idle` as a
   second check. Finish or move any existing platform GPU jobs before
   changing the plugin configuration.
2. Remove the scheduling gate:

   ```bash
   kubectl --context "$CONTEXT" label node "$WORKER" "$GATE-"
   kubectl --context "$CONTEXT" -n kube-system get ds volcano-device-plugin
   ```

   Wait until its desired and current counts are both zero. Keep the gate
   absent while editing and syncing the new configuration.
3. Record all eight UUIDs from `inventory.txt` as the approved inventory.
   Update the management-side `spec.safety.gpuAllowList` if that resource
   remains the authoritative input for future reconciles. Review the live
   node's allow-list metadata after the change. In GitOps, change the worker's
   `filterdevices.uuid` to `[]` and replace both containers'
   `NVIDIA_VISIBLE_DEVICES` values with all eight **explicit** CDI names:

   ```bash
   sed 's|^|nvidia.com/gpu=|' "$INVENTORY_DIR/inventory.txt" | paste -sd, -
   ```

   Keep the hostname gate, unprivileged containers, and CRI-native CDI
   strategy. DCGM already collects from all eight and needs no change. Full
   sync the rehearsal application with the scheduling gate still absent.

4. Check the synced manifest, re-enable the gate, then test the handover:

   ```bash
   "$cluster_check" --check-config --all-gpus "$CONTEXT" "$WORKER" "$INVENTORY_DIR" "$WORKER_STATE_DIR"
   kubectl --context "$CONTEXT" label node "$WORKER" "$GATE=on" --overwrite
   "$cluster_check" --all-gpus "$CONTEXT" "$WORKER" "$INVENTORY_DIR" "$WORKER_STATE_DIR"
   ```

   The handover passes when CUDA runs on exactly the eight cards, Volcano
   rejects a nine-card request, and DCGM still reports all eight. If any check
   fails, remove the gate and restore the last known configuration before
   enabling it again.
