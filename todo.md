# Next batch: Docker as a second runtime

Cell runs every instance as a Firecracker microVM. This batch adds Docker as a
second runtime, selected per instance, beside Firecracker. gVisor (`runsc`) and
GPUs (`nvproxy`) come after, as Docker configurations, so the design below
leaves room for them without building them yet.

This machine has Docker 29.9 (API 1.56, containerd snapshotter, cgroup v2,
systemd cgroup driver) with `runc`, `runsc`, `runsc-kvm`, and `runsc-nvidia`
registered, and an NVIDIA GPU.

## Where Firecracker is assumed today

- **Supervisor** (`supervisor.rs`, `supervisor/prepare.rs`, `monitor.rs`): one
  `run` builds the Firecracker config, spawns Firecracker or the jailer,
  restores snapshots, flushes `private.ext4` and volume files, and records
  `VmmState`. `SupervisorConfig` carries `firecracker`, `jailer`, and
  `RuntimeMode`.
- **Host-to-guest transport:** about 15 call sites compute
  `vm_root(..).join("vsock.sock")` and speak Firecracker's `CONNECT <port>`
  handshake: management, publications, attachments, private services, ingress,
  workspaces, the guest gateway (`vsock.sock_<port>`), and checkpoints.
- **Guest agent** (`cell-agent`): it must be PID 1, reads the attempt and flags
  from `/proc/cmdline`, chroots the application into `/run/app`, listens on
  vsock, mounts volumes from block devices, writes DNS, calls `/bin/busybox`,
  and reboots to exit.
- **Images:** `InstanceSpec::image` is the identity of a *prepared* image
  (kernel, runtime disk, application ext4) built by a builder VM.
  `PreparedImage` has only that shape.
- **Storage:** instance data is `instances/<id>/private.ext4`; volumes are
  `data.ext4` files attached as block devices; `ResourceLimits::writable_mib`
  preallocates the disk.
- **Networking:** a per-attempt TAP and nftables (`NetworkLease`); the
  restricted-egress proxy sits at the TAP gateway address (`PROXY_ADDRESS`).
- **Worker and cluster:** `DriverPaths { cell, firecracker, jailer }`, VMM
  memory overhead in admission, a capability set that assumes Firecracker, and
  `doctor` checks for KVM and Firecracker only.
- **Firecracker-only features:** checkpoints and restore, filesystem
  templates, management boots for stopped-instance files, workspaces (agent
  FUSE client over vsock), and private networks.

## Decisions

Each one is my pick; say so if you want another.

1. **The runtime is part of the instance spec.** `InstanceSpec::runtime:
   Runtime`, a closed enum (`Firecracker`, `Docker`). A request never names a
   Docker runtime, image option, or host path. The worker maps `Runtime` to
   concrete settings, so gVisor later becomes a new variant (for example
   `Gvisor`, which the worker maps to Docker's `runsc`) rather than a
   free-form string. The CLI and manifests take `--runtime` / `runtime =`,
   with `firecracker` as the CLI's choice when omitted. The stored spec
   always has it.
2. **One guest agent everywhere.** Inside a container, `cell-agent` is the
   entrypoint and PID 1, from a read-only bind mount of the static musl
   binary. It keeps the existing protocol, so exec, logs, readiness, stop
   signals, port forwarding, copy, the local Cell socket, ledgers, children,
   and secrets work the same way on both runtimes. Docker's own logs and exec
   are not used.
3. **A guest channel replaces vsock in the host and agent code.** Addressing
   stays port-based:
   - host to guest: `connect(port)`
   - guest to host: `listen(port)`

   Firecracker uses its vsock Unix socket. Docker uses a per-attempt host
   directory of Unix sockets, bind-mounted into the container (agent listens
   on `guest-<port>.sock`, host listens on `host-<port>.sock`).
4. **Docker containers have no network by default.** `--network none`.
   Published ports, restricted egress, and the local Cell socket all go
   through the channel, the way they do from a VM today. The agent serves the
   egress proxy on container loopback and splices it to the host gateway.
   Public egress joins a cell-managed bridge network whose protected
   destinations are blocked with the same `network/blocked4.nft` ranges.
5. **One Docker container per instance, started once per attempt.** The
   container's writable layer is the instance's private storage, so stop and
   start keep data the way `private.ext4` does. Each start is a fresh agent
   boot with a new attempt identity, and removing the instance removes the
   container. Containers carry labels (`cell.instance`, `cell.attempt`,
   `cell.node`) for recovery and garbage collection.
6. **Volumes have a backing kind.** Block volumes (ext4 file, Firecracker)
   and directory volumes (bind mount, Docker). A volume is created for one
   kind, and a mount with the wrong kind for the spec's runtime is refused at
   validation. Loop-mounting ext4 on the host for Docker would need root and
   is not planned.
7. **Images separate source from preparation.** `InstanceSpec::image` becomes
   the OCI source identity (manifest digest). Each runtime prepares it:
   - Firecracker: kernel, runtime disk, and application ext4, as today
   - Docker: the image loaded into the daemon through the Engine API from
     Cell's OCI cache, checked against the expected digest after loading

   Image defaults (argv, env, user, workdir, stop signal) come from the OCI
   config and are shared by both. The catalog is keyed by `(source, runtime)`.

   Cell pulls every image itself (`cell-registry` on a worker), for both
   runtimes, and the Docker daemon never pulls. This gives one digest, one
   platform check, one size cap, and one set of defaults. It also means remote
   image transfer works for Docker workers, registry credentials stay in Cell,
   and `cell image import` takes the same path as Docker Hub.
8. **Talk to the Docker Engine API through `bollard`, not the CLI.** Use a
   current-thread runtime in the synchronous supervisor, and check a minimum
   API version at startup.
   The worker takes the socket path from host configuration only.
9. **Isolation is reported, not assumed.** `runc` containers are not
   hostile-code containment. `inspect` and the node report state each
   runtime's isolation, so trusted-only runtimes are visible, and the
   containment work (jailer, then gVisor) has a place to report into.
10. **Missing features are refused at the API.** The worker reports
    capabilities per runtime, placement filters on them, and validation
    rejects a spec that asks a runtime for something it lacks, before any
    durable record. Nothing is silently ignored.

## Ground rules

- Phase 1 changes nothing observable. Firecracker keeps working after every
  step, with `just lint`, `just test`, `just test-guest-protocol` (local and
  `--enrolled`), `just test-restricted-network --vm --broker`, and the crawler
  swarm `--kill-worker` passing.
- No backwards compatibility. Rename freely, bump `versions::STATE`,
  `versions::CLUSTER`, and `cell_protocol::VERSION` when shapes change, and
  delete the old shape.
- Prefer enums and `match` over trait objects for runtime dispatch, matching
  the rest of the code base.
- Follow the comment rule in `AGENTS.md`.

## Phase 1: make the runtime a seam (Firecracker only)

Done. `just lint` and `just test` pass. Acceptance passes:

- `just test-guest-protocol`, local and `--enrolled` (8 of 8 each)
- `just test-restricted-network --vm --broker`, and with `--brokered`
- the crawler swarm with `--kill-worker`, local and `--enrolled`
- `scripts/test_guest.py` against the rebuilt `fixtures/hello`

`scripts/test_private_network.py` was not run: it needs Postgres and API OCI
layouts under `.artifacts/private-network/` that are not on this machine. The
private branch of the guest network is covered by a unit test
(`runtime::tests`) and is the same `/init` case as before.

- [x] **Guest channel (host side).** `runtime::Channel` (`Vsock { socket }`)
      replaces `host::guest_request`, `host::connect_vsock`, the hand-written
      async `CONNECT` in `publication/http/forward.rs`, and every
      `vm_root(..).join("vsock.sock")`. It offers `of(state, config)`,
      `connect`, `connect_async`, `request`, `request_timeout`,
      `listener(port)` for guest-initiated ports, and the one socket path
      `check`. Endpoint types that carried a socket path (`GuestEndpoint`,
      `Selection::Local`, `management::State::Ready`,
      `network::Destination::Local`, workspace routes, `private_network::Route`)
      carry a `Channel`.
- [x] **Guest channel (agent side).** `cell-agent/src/transport.rs`:
      `Transport::{Vsock, Unix(directory)}` with `listen(port)` and
      `connect(port)`, and `Listener`/`Stream` enums. The main listener,
      sessions, copy, forwarding, the local Cell socket splice, and the
      workspace client use it. Unix sockets are named by
      `cell_protocol::boot::{guest_socket, host_socket}`, so the host side
      for Docker uses the same names. Unit tests cover the Unix variant.
- [x] **Typed boot config.** `cell_protocol::boot::BootConfig` (attempt,
      platform, purpose, `fresh_template`, `network`, `tcp_ports`) is one
      hex-encoded `cell.boot=` kernel argument, or `boot.json` in the
      container channel directory. `runtime::boot_config(config, platform)`
      builds it on the host. The local socket is always served, so its flag
      is gone. `/init` asks `cell-agent boot-network` for the network
      instead of matching kernel flags, and the workspace service and
      `scripts/guest_images.py::boot_argument` read the same shape.
      `cell_protocol::VERSION` is 4.
- [x] **Agent platform.** `cell-agent/src/platform.rs` loads the boot config
      once and decides:
      - the application root (`/run/app` or `/`), used by launch, exec
        sessions, copy, volumes, and workspace targets
      - whether the local socket gets its own tmpfs
      - shutdown: reboot, or return so the container exits

      The agent calls `sync(2)` instead of `/bin/busybox sync`. DNS, volume
      mounts, and template freshness stay host decisions carried in the boot
      config and guest actions.
- [x] **Runtime-neutral supervisor.** `runtime/firecracker.rs` owns the VM
      directory, disk and config preparation (formerly
      `supervisor/prepare.rs`), the direct or jailer command, and flushing
      disks on exit. `supervisor::run` dispatches on
      `SupervisorConfig::runtime: RuntimeConfig::Firecracker(Firecracker)`.
      Renames: `VmmState` to `ProcessState`, and the `vmm` status field to
      `runtime` (scripts updated). `vm_root` is `runtime_dir`.
      `versions::STATE` is 3.

      Kept on purpose:
      - `Running { process }`: a container's init process has the same PID
        and start-time identity, so no `RuntimeHandle` is needed.
      - `RuntimeMode` stays worker-wide, because it also decides how the
        supervisor is hosted (systemd unit or direct child) and the secret
        handoff, which Docker needs too.
      - `serial-log.json` and the "serial" log kind are user-facing (over 200
        references). A container's runtime output can go to the same file.
- [x] **Worker runtime configuration.** `DriverPaths { cell, firecracker:
      Firecracker }`, and `DriverPaths::runtime(spec.runtime)` builds the
      supervisor's `RuntimeConfig` for launches and management boots. Phase 2
      adds `docker: Option<Docker>` and the error for a missing runtime.
      Per-runtime admission overhead moves to phase 2 too, because placement
      uses the overhead each worker reports and only Docker's differs.
- [x] **Runtime in the spec and cluster.** `domain::Runtime` (`firecracker`)
      is in `InstanceSpec`, `RunSpec`, and workload templates (`runtime =` in
      manifests), with `cell run --runtime`. The node report's `runtime`
      string is `runtimes: BTreeSet<Runtime>`, enrollment requires at least
      one, and placement rejects workers without the spec's runtime
      ("no online worker supports the instance's runtime"), with a test.
      `versions::CLUSTER` is 3. `inspect` shows the runtime through the
      spec. A `ps` column, per-runtime capability sets, isolation in the
      report, and `Runtime::validate` come with Docker, the first runtime
      whose support differs.
- [ ] Moved to phase 2: **image source and preparation.** The preparation
      recipe (`ConversionKey`) already hashes everything that defines a
      preparation. The Docker variant adds the runtime to the recipe and keys
      the name catalog by runtime. `InstanceSpec::image` can stay the pinned
      prepared identity, which then names a runtime-specific preparation,
      so remote image transfer keeps working by content. Build it with Docker
      image loading, which is the first thing that can test it.
- [ ] Moved to phase 2: **storage seam.** Firecracker disk preparation and
      flushing are behind the runtime match already. Directory volumes and
      `volume::Backing` need the Docker backend to create and test them.

Found and fixed along the way:

- `cluster/proxy/routes.rs` built publication routes with
  `versions::CLUSTER`, but `publication::Route` only accepts
  `versions::STATE`. They matched only because both were 2.
- The guest's network setup in `guest/init` read `cell.egress=public` and
  `cell.network=private` directly. Removing those flags left restricted VMs
  without a route; the init script now asks the agent.

Known flake: `cluster::p2p::tests::test_independent_control_selection_...`
sometimes times out (`Elapsed`) under the full suite (2 of about 8 runs) and
passes alone. It does not touch code changed here.

## Phase 2: Docker runtime, minimum

- [ ] **Image source and preparation** and the **storage seam**, moved from
      phase 1 (see there).
- [ ] **Worker runtimes.** `DriverPaths::docker: Option<Docker>` from worker
      flags, per-runtime supervisor overhead in admission and in the
      scheduling report, per-runtime capability sets and isolation in the
      node report, `Runtime::validate(spec)` at the API, and a runtime column
      in `ps`.
- [ ] **Engine client.** Add `runtime/docker/engine.rs`: ping and version
      check, image load and inspect, and container create, start, wait, kill,
      stop, inspect, remove, and list by label. Keep it as a thin typed layer
      with no Cell policy in it.
- [ ] **Image preparation.** Load the cached OCI layout into Docker (the
      containerd snapshotter accepts OCI archives), check the digest, and
      record the prepared image. Pruning removes Cell-loaded images that no
      retained instance or cache entry references, and only images Cell
      labelled.
- [ ] **Registry credentials.** Pulls are anonymous today, so private
      repositories fail, and workers behind one NAT hit Docker Hub's
      anonymous rate limit. Add per-registry credentials stored as Cell
      secrets (`cell registry login HOST` or similar). The pulling worker
      exchanges them for registry tokens during the pull. Nothing is written
      to Docker's config, and credentials never appear in specs or logs. This
      applies to both runtimes. Test against a local registry fixture with
      authentication, and against a private Docker Hub repository.
- [ ] **Image `VOLUME` declarations.** On Docker the daemon would create
      anonymous volumes for them that Cell does not track, so the container
      spec cancels them and those paths stay in the container's writable
      layer, as they stay on the instance disk on Firecracker. Test with an
      image that declares `VOLUME` (for example `postgres`): data survives
      stop and start, and no Docker volumes are left after `rm`.
- [ ] **Container spec.** Add a pure function from `SupervisorConfig` to the
      container create request, unit-tested without a daemon. It sets:
      - entrypoint: the agent at `/.cell/agent`
      - bind mounts: the agent (read-only) and the channel directory
      - `--network none`
      - `NanoCpus`, `Memory` = `MemorySwap`, and `PidsLimit`
      - no `--init`
      - default capabilities minus `NET_RAW`, and `no-new-privileges`
      - labels
      - no host paths from the request
- [ ] **Docker backend.** Implement the runtime enum's Docker arm:
      - prepare: create the container if the instance has none, and write
        `boot.json` and the channel directory
      - start, then wait for the agent's `Hello` over the channel
      - stop through the agent, then a Docker kill at the deadline
      - wait for exit and record the exit code
      - release: nothing to flush; the container is kept for the next attempt
- [ ] **Recovery and garbage collection.** A container outlives its
      supervisor. Worker recovery finds containers by `cell.attempt`. One
      whose supervisor is gone becomes `Unknown`, then is stopped. Garbage
      collection removes Cell-labelled containers on this node that have no
      retained instance. Fault-injection checkpoints mirror the Firecracker
      ones (`supervisor_vmm_starting`).
- [ ] **Published ports.** Use the existing `Publications` over the Docker
      channel. Nothing binds inside Docker's network.
- [ ] **Lifecycle.** Support run, `--rm`, stop, start, restart policy,
      `auto_remove`, `logs`, `exec` (including `-it` sessions), and `rm`, with
      ordinary services and jobs.
- [ ] **Doctor.** `cell doctor` checks the daemon, API version, cgroup v2,
      the agent binary, and the bridge network, per configured runtime.
- [ ] **Acceptance.** Add `scripts/test_docker.py` (`just test-docker`). It
      covers:
      - `run --rm` output and exit code
      - a detached nginx with `-p`
      - logs, exec, and an interactive session
      - stop and start keeping written files
      - restart on failure
      - `rm` removing the container
      - a killed supervisor and worker recovering cleanly
      - no Cell containers left after the run

## Phase 3: Docker parity

- [ ] **Restricted egress.** The agent serves the proxy on container loopback
      and splices it over the channel to the host gateway.
      `LaunchEnvironment::configure_proxy` takes the address per runtime. The
      broker and the `brokered:` credentials work unchanged. Run
      `test_restricted_network.py --runtime docker --broker` (and
      `--brokered`).
- [ ] **Public egress.** Create a cell-managed Docker bridge network, block
      protected destinations (the shared ranges) in the `DOCKER-USER` chain or
      our own nftables table, and set DNS through Docker. Test public HTTP and
      blocked metadata and private addresses.
- [ ] **Directory volumes.** Create, mount, size accounting, removal, and
      `cell volume` commands for directory backing.
- [ ] **Copy.** For running containers, copy through the agent (unchanged).
      For stopped instances, use the Engine archive API on the stopped
      container, replacing management boots for Docker. Use the same
      ownership and size checks as `cell-files`.
- [ ] **Secrets and the local Cell socket.** Managed secret environments,
      ledgers, children, and the guest gateway over the Docker channel.
      Decide whether a child may pick another runtime (default: a child
      inherits its parent's runtime, and the budget may allow others).
- [ ] **Workloads, jobs, job groups, pools, autoscale, restart.** Make every
      controller path that builds a spec carry the runtime. Pools keep warm
      containers.
- [ ] **Cluster.** An enrolled worker with only Docker, and a mixed cluster
      where placement sends each spec to a worker with its runtime. Run
      `test_guest_protocol.py --runtime docker` (local and `--enrolled`) and
      `test_crawler_swarm.py --runtime docker --kill-worker`.
- [ ] **Resource accounting.** Docker containers count `cpu` and `memory`
      in admission like VMs. `writable_mib` is not enforced for Docker for
      now.

## Later (designed for, not built in this batch)

- **gVisor.** `Runtime::Gvisor` maps to Docker's `runsc` (and `runsc-kvm`
  where KVM is present). It is the containment option for containers. Gate it
  on a hostile-code acceptance test.
- **GPUs.** Add `ResourceLimits::gpus` and a `Gpu` capability with device
  inventory in the node report and admission:
  - Docker with `runc`: CDI devices through the NVIDIA toolkit
  - gVisor: `runsc-nvidia` (`nvproxy`)
  - Firecracker: no GPUs (PCI passthrough is out of scope)
- **More platforms.** Images must offer `linux/amd64` today. arm64 needs
  arm64 Firecracker hosts and guest assets. Docker on arm64 is easy, but the
  two runtimes should not diverge.
- **More image config.** `HEALTHCHECK` and `EXPOSE` are ignored; readiness
  and published ports stay explicit in the manifest. Importing a simple
  healthcheck command as a readiness default is possible later.
- **Store each image once.** A Docker worker keeps an image in Cell's cache
  and in containerd's store. If that costs too much disk, drop the cached
  source after a verified load and pull again when needed.
- **Docker checkpoints** (CRIU for `runc`, `runsc checkpoint` for gVisor),
  **templates** (`docker commit` or snapshotter clones), **workspaces**
  (FUSE in containers), and **private networks** for Docker. Each one is
  refused through capabilities until built.

## Done when

- Phase 1 has landed with no behavior change and all Firecracker acceptance
  runs passing.
- `just test-docker` passes, and the guest protocol, restricted network, and
  crawler swarm suites pass with `--runtime docker`, local and enrolled.
- An image from a private Docker Hub repository runs on both runtimes with
  credentials stored in Cell.
- A spec that asks a runtime for an unsupported feature is refused at the API
  with a clear error, and placement never sends a spec to a worker without
  its runtime.
