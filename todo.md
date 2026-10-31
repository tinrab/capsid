# Next batch: gVisor for Docker instances

Docker instances run under `runc`: the application shares the host kernel,
so a container is not containment for hostile code. gVisor (`runsc`) puts a
user-space kernel between the application and the host. This batch makes
gVisor an option of Cell's Docker runtime, selected per instance.

Everything that runs on the development machine is built and passes. What
needs root or the gVisor daemon flags is tracked in
[docs/future-work.md](docs/future-work.md), with the commands to run.

The Docker runtime batch is done (see git history up to `71fef46`): Docker
instances run with the guest agent as PID 1, talk to the host over Unix
sockets in a bind-mounted channel directory, and have no network of their
own.

## What this machine does today (checked 2026-10-31)

- Docker registers `runsc`, `runsc-kvm` (`--platform=kvm`), and
  `runsc-nvidia` (`--nvproxy --nvproxy-driver-version=615.71.09`) from
  gVisor 20261026.0, and `nvidia-smi` sees one GPU.
- **The channel does not work under gVisor as configured.** With the
  default `--host-uds=none`, a container can neither connect to a host
  socket in a bind mount (connection refused) nor create one the host can
  see. Both work under `runc`. Every Cell feature on Docker goes through
  that channel.
- **Root filesystem writes do not persist.** gVisor overlays the root
  filesystem by default (`--overlay2=root:self`): a file written before
  `docker stop` is gone after `docker start`, and Docker's writable layer
  only holds a `.gvisor.filestore.*` file. Cell keeps an instance's private
  storage in that writable layer.
- Inside gVisor, `uname -r` reports `4.19.0-gvisor`.

## Host prerequisites (you)

The runtime arguments live in the Docker daemon configuration, which needs
root. Add to every gVisor runtime:

- `--host-uds=all`: lets the sandbox connect to and create Unix sockets in
  its bind mounts. A Cell container's only bind mounts are the channel
  directory and the read-only agent binary; volumes are Docker named
  volumes.
- `--overlay2=none`: root filesystem writes go to Docker's writable layer,
  so stop and start keep files, as under `runc`. File I/O is slower.

On NixOS, roughly:

```nix
virtualisation.docker.daemon.settings.runtimes = {
  runsc.runtimeArgs = [ "--host-uds=all" "--overlay2=none" ];
  runsc-kvm.runtimeArgs = [ "--platform=kvm" "--host-uds=all" "--overlay2=none" ];
  runsc-nvidia.runtimeArgs = [
    "--nvproxy" "--nvproxy-driver-version=615.71.09"
    "--host-uds=all" "--overlay2=none"
  ];
};
```

Keep the existing `path` of each runtime. Both flags must be in the daemon
configuration: gVisor (20261026.0) takes per-container flags only through
`dev.gvisor.flag.<name>` annotations, which need `--allow-flag-override`, a
daemon-level flag gVisor documents as for debugging. Then check with `cell
doctor --docker-socket /var/run/docker.sock --gvisor-runtime runsc`.

## Decisions

Each one is my pick; say so if you want another.

1. **gVisor is an option of the Docker runtime, not a third runtime.**
   `InstanceSpec::isolation: Isolation`, a closed enum: `Standard` (what the
   runtime gives: a microVM for Firecracker, `runc` for Docker) and
   `Gvisor` (Docker only). Images, the image catalog, Docker volumes, the
   channel, garbage collection, and recovery stay shared with `runc`
   containers. A separate `Runtime::Gvisor` would split the image catalog
   and import every image twice.
2. **The request never names a Docker runtime.** The worker maps
   `Isolation::Gvisor` to a Docker runtime name from host configuration
   (`cell worker --gvisor-runtime runsc-kvm`, and the same flag on `cell
   daemon`). gVisor is opt-in per node: without the flag, nothing is probed.
   The gVisor platform (systrap or KVM) is a node choice, not a spec field.
3. **A worker reports gVisor only after proving it works.** At startup the
   worker checks that the configured runtime is registered and runs a probe
   container under it: the agent from the guest bundle in a one-file image
   built from the agent binary, checking both channel directions and that a
   root filesystem write survives a restart. A failed probe means the node
   report omits `gvisor`, and `cell doctor` prints why and which runtime
   arguments are missing.
4. **Isolation never weakens.** A gVisor instance's children run under
   gVisor (children already inherit their parent's runtime), and workload
   templates, run specs, and private service backends carry the isolation.
5. **Missing features are refused at the API,** as for Docker today:
   `Isolation::Gvisor` with Firecracker, and gVisor on a cluster with no
   worker reporting it, fail before any durable record (`Rejection::Isolation`
   in placement).
6. **gVisor's overhead counts in admission.** `Runtime::supervisor_memory_mib`
   takes the isolation; the gVisor figure comes from measuring the sentry
   and gofer under the guest protocol suite.

## Phase 1: the model and the refusals

Done. `just lint` and `just test` pass.

- [x] `Isolation` (`standard`, `gvisor`) in `domain.rs`, on `InstanceSpec`,
      `RunSpec`, and the workload template (`isolation =` in manifests),
      with `cell run --isolation`. Children inherit their parent's runtime
      and isolation. `Runtime::validate_isolation` refuses gVisor on
      Firecracker for runs and instances. `cell ps` shows `docker+gvisor`.
      No state version bump: the field is optional and defaults to
      `standard`.
- [x] Admission counts 96 MiB of supervisor overhead for a gVisor container
      (32 for `runc`), a guess until phase 2 measures it.
- [x] `Docker::gvisor` holds the runtime name. `Worker::open` runs the probe
      (`runtime/docker/probe.rs`) in `gvisor-probe/` under the worker root:
      a throwaway `cell-probe:1` container (an image with only `/tmp`, built
      through the Engine API) runs `cell-agent container-probe` twice. A
      failure is logged with the runtime argument to add, and clears the
      name, so the node omits `Capability::Gvisor`; placement then answers
      `Rejection::Isolation` and the worker refuses gVisor specs.
- [x] `cell doctor --docker-socket S --gvisor-runtime R` checks that `R` is
      registered with `--host-uds=all` and `--overlay2=none`.
- [x] Checked on this machine before the host prerequisites: the probe fails
      with "the container cannot reach the host over its channel; the
      runtime needs --host-uds=all", the node reports no `gvisor`, and `cell
      run --isolation gvisor` is refused before any pull. With `runc` standing
      in for gVisor (`just test-docker --isolation gvisor --gvisor-runtime
      runc`), the probe passes and all 16 checks pass, which covers the
      plumbing. `test_docker.py` now follows only its own containers'
      volumes: other software on this Docker host creates anonymous volumes
      during a run.

## Phase 2: run under gVisor

- [x] `HostConfig.runtime` from the worker's mapping in `runtime/docker.rs`;
      everything else in the container spec stays as for `runc`.
- Moved to [docs/future-work.md](docs/future-work.md#gvisor-with-the-required-runtime-flags):
  fixing what breaks in the agent under gVisor, recovery under gVisor, and
  measuring through Cell.
- [x] Startup time and memory overhead for `runsc` and `runsc-kvm`, measured
  with plain `docker run` (alpine, idle, 256 MiB limit, three starts each),
  before Cell's channel works under gVisor:

  | runtime     | start (s)        | host RSS of the shim tree | in the memory cgroup |
  | ----------- | ---------------- | ------------------------- | -------------------- |
  | `runc`      | 0.3 to 0.8       | 12 MiB                    | 0.4 MiB              |
  | `runsc`     | 0.33 to 0.43     | 57 MiB                    | 12 MiB               |
  | `runsc-kvm` | 0.31 to 0.45     | 54 MiB                    | 15 MiB               |

  gVisor adds about 45 MiB per container outside the container's limit (the
  sentry and gofer), so 96 MiB of supervisor overhead for gVisor against 32
  for `runc` has headroom. Startup is no slower than `runc`. Repeat through
  Cell once the probe passes, and under load.
- [x] Acceptance suites ready; the gVisor runs are in
      [docs/future-work.md](docs/future-work.md#gvisor-with-the-required-runtime-flags).
      Each takes `--isolation gvisor` (default runtime `runsc`;
      `--gvisor-runtime runsc-kvm` for the KVM platform):
  - `just test-docker` (16 checks; add `--gpu` for 18)
  - `just test-guest-protocol --runtime docker`, local and `--enrolled`
  - `just test-restricted-network --vm --broker --runtime docker`
  - `just test-crawler-swarm --runtime docker --kill-worker` (Chromium with
    `--no-sandbox` under gVisor)
  - `just test-gvisor`

  All four suites take `--isolation` and `--gvisor-runtime` now. With `runc`
  standing in for gVisor they pass: `test-docker` (16, and 18 with `--gpu`),
  the guest protocol suite locally (8 of 8, children inheriting the
  isolation), the restricted network broker run, and the crawler swarm
  locally (8 of 8 sites).

## Phase 3: containment

- [x] **A hostile-code acceptance test**, `just test-gvisor`. Its gVisor run
      is in [docs/future-work.md](docs/future-work.md#gvisor-with-the-required-runtime-flags).
      `scripts/containment_checks.py`
      runs inside a Python instance, and the test runs it through Cell:
      - the kernel is gVisor's (`uname -r`)
      - `io_uring_setup`, `bpf`, `perf_event_open`, `kexec_load`,
        `init_module`, and `userfaultfd` are refused, and so is `mount`
      - the host's block devices, kernel symbols, and loaded modules are
        invisible
      - a fork bomb and a memory hog hit a limit or are killed, and a canary
        instance keeps answering `exec`

      `just test-gvisor --isolation standard` documents `runc` through Cell:
      the syscalls, `mount`, processes, and memory are bounded (Docker's
      seccomp profile and cgroups), but the container sees the host kernel
      (6.18.57), its block devices (`nvme0n1`, `dm-0`, loops), all 412,673
      kernel symbols in `/proc/kallsyms`, and its loaded modules. The same
      static checks all pass under plain `docker run --runtime runsc`. Under
      gVisor, a fork bomb or memory hog OOM-kills the whole sandbox (exit
      137), not one process, which the test counts as bounded. The
      `/proc/self/exe` overwrite check was dropped: it does not reach the
      host's runtime binary from inside either runtime, so it proves
      nothing.
- [x] **An operator policy for untrusted work:** `--require-isolation
      gvisor` on `cell worker` and `cell daemon` makes the worker refuse
      `runc` containers, so a node meant for untrusted code cannot run them
      by mistake. The node report carries `minimum_isolation`, and placement
      answers `Rejection::Isolation`. Checked with `runc` standing in for
      gVisor: a standard Docker run is refused, a gVisor one runs.
- [x] `inspect` shows an instance's `isolation` when it is not standard, and
      the node report carries `gvisor` and `gvisor_gpus` among its
      capabilities and its `minimum_isolation`.

## Phase 4: GPUs under gVisor

GPU support for Docker in general is built and passes here; the gVisor part
waits on the host prerequisites.

- [x] `ResourceLimits::gpus` (`cell run --gpus N`, `gpus =` in manifest
      resources). Firecracker refuses GPUs.
- [x] The worker asks Docker for its CDI devices (`DiscoveredDevices`, kind
      `nvidia.com/gpu`, without the `all` alias) at startup and reports
      their count in the node's capacity. Placement answers `Rejection::Gpus`
      when no worker has enough, and waits for capacity when they are taken.
- [x] **A GPU stays assigned to its instance until the instance is removed.**
      Docker fixes a container's devices at creation, and Cell keeps the
      container across stop and start, so stopped instances hold their GPUs
      the way they hold their writable storage. Admission and placement
      count GPUs over every retained instance. The supervisor picks free
      device names under a lock (`docker-gpus.lock`), from the devices that
      no container of the node holds, and passes them as a CDI
      `DeviceRequest`. Docker's `--gpus` path is not used: on this host it
      fails with "AMD CDI spec not found".
- [x] Under gVisor, GPU instances use the worker's `--gvisor-gpu-runtime`
      (`runsc-nvidia`, with `nvproxy`), probed like `--gvisor-runtime`, and
      reported as `Capability::GvisorGpus`. Plain `docker run --runtime
      runsc-nvidia --device nvidia.com/gpu=0` already shows the GPU with
      `nvidia-smi -L`, as `runc` does.
- [x] `just test-docker --gpu` passes (17 checks): `nvidia-smi -L` in a
      Debian container, and a run that waits while every GPU is held, keeps
      waiting when the holder stops, and starts once the holder is removed.
      With `runc` standing in for both gVisor runtimes, `--isolation gvisor`
      passes the same checks.
- [x] The gVisor GPU probe attaches one of Docker's GPUs, and the agent
      (`container-probe --gpu`) requires `/dev/nvidiactl`; with `runc`
      standing in, `just test-docker --gpu --isolation gvisor` passes all 18
      checks. `cell doctor --gvisor-gpu-runtime R` also checks `--nvproxy`
      and compares a pinned `--nvproxy-driver-version` with the host driver
      (`/proc/driver/nvidia/version`). Here the pin (615.71.09) does not
      match the host (615.78.08).
- The `runsc-nvidia` run and a CUDA program are in
  [docs/future-work.md](docs/future-work.md#gpus-under-gvisor).

## Later

- Checkpoints under gVisor, direct networking for Docker, and user
  namespaces need root: see [docs/future-work.md](docs/future-work.md).
- Other Docker work, not gVisor-specific: brokered egress (the egress proxy
  serving broker routes beside public destinations), the image
  `HEALTHCHECK` as a readiness default, and the `writable_mib` limit.

## Done when

- [x] gVisor is an isolation option of the Docker runtime, proven by a
      startup probe, with a doctor check and a policy that keeps `runc` off
      nodes meant for untrusted code.
- [x] A spec that asks for gVisor where it is unavailable is refused at the
      API with a clear error, and placement never sends it to a node without
      a probed runtime.
- [x] Every suite takes `--isolation gvisor`, and passes with `runc` standing
      in for gVisor.
- [x] The hostile-code test exists and documents what `runc` exposes.
- [x] GPU instances run with Docker, assigned until removal.

The runs against real gVisor (the suites, the hostile-code test, and GPUs
with `nvproxy`) need the host prerequisites and are tracked in
[docs/future-work.md](docs/future-work.md).
