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
   on `g<port>`, host listens on `h<port>`; short because Unix socket paths
   are limited to 108 bytes).
4. **Docker containers have no network by default.** `--network none`.
   Published ports, restricted egress, and the local Cell socket all go
   through the channel, the way they do from a VM today. The agent serves the
   egress proxy on container loopback and splices it to the host gateway.
   Public egress goes through the same proxy, in a mode that admits any
   public destination (built in phase 3; see there).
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
- [x] Moved to phase 2 and done there: **image source and preparation.** The preparation
      recipe (`ConversionKey`) already hashes everything that defines a
      preparation. The Docker variant adds the runtime to the recipe and keys
      the name catalog by runtime. `InstanceSpec::image` can stay the pinned
      prepared identity, which then names a runtime-specific preparation,
      so remote image transfer keeps working by content. Build it with Docker
      image loading, which is the first thing that can test it.
- [x] Moved to phase 2 and done there: **storage seam.** Firecracker disk preparation and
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

Done. `just lint` and `just test` pass. Acceptance passes:

- `just test-docker` (12 checks)
- `just test-registry-login` (5 checks)
- the Firecracker guest protocol (8 of 8) and restricted network broker runs
  after these changes

A daemon started with `--docker-socket` runs `runtime = "docker"` instances.

- [x] **Runtime and worker configuration.** `Runtime::Docker`,
      `RuntimeConfig::Docker(Docker { socket, agent })`, and
      `DriverPaths::docker`. The agent is the static `cell-agent` from the
      guest asset bundle (bundle schema 10). The worker pings the engine at
      startup, reports `docker` in its node report, and reserves 32 MiB of
      supervisor overhead per container instead of the VMM's 128 MiB.
      `Runtime::validate` refuses Docker specs with egress, private networks,
      volumes, or workspaces, and templates require Firecracker. `ps` and
      `image ls` show the runtime.
- [x] **Engine client.** `runtime/docker.rs` is a thin `bollard` layer. Each
      exchange runs on its own thread and current-thread runtime, so the
      synchronous supervisor and async callers share it. It covers
      ping and version, image load, inspect, and remove, and container create,
      start, inspect, kill, remove, and list by label.
- [x] **Image source and preparation.** The catalog is keyed by name and
      runtime (`images.db` version 3); imports and pulls take `--runtime`.
      The executor's Docker branch validates and resolves the OCI archive with
      the builder's own library code (`unpack_transport`, `VerifiedImage`) on
      the host, loads the archive through the Engine API, checks that Docker
      reports the selected manifest, and records `images/<id>/container.json`.
      `InstanceSpec::image` stays the prepared identity.
- [x] **Container spec.** Built by a pure, unit-tested function from the
      supervisor configuration:
      - the agent as entrypoint and user `0:0`, with image `CMD` and `ENV`
        cleared (the agent launches the application with the spec's argv,
        environment, and user)
      - read-only bind of the agent, a bind of the instance's channel
        directory, and an anonymous volume for the agent's own state
      - no network, CPU and memory limits with swap equal to memory, a pids
        limit, `NET_RAW` dropped, `no-new-privileges`, and a tmpfs for the
        local Cell socket
      - labels for the instance and the owning Cell state directory
- [x] **Docker backend.** One container per instance. The supervisor writes
      `boot.json`, creates the container on the first attempt (refusing to
      replace a missing one for a retained instance), starts it, and watches
      it through a `Process` enum shared with the VMM child. A container
      needs no disk claims, TAP lease, or serial capture.
- [x] **Storage.** The container's writable layer is the instance's storage;
      stop and start keep files. Image `VOLUME` paths and the agent's state
      are anonymous volumes, removed with the container.
- [x] **Recovery and garbage collection.** A restarted daemon adopts a
      running container. A container whose supervisor died is killed through
      the Engine API. Instance removal removes the container. Every 60 seconds
      the worker removes containers labelled with its state directory whose
      instance is gone, and removes images whose records the cache collector
      deleted (tombstones in `docker-images/`, kept while a container uses
      the image).
- [x] **Published ports, logs, exec, sessions.** These are unchanged host
      code over the Unix channel.
- [x] **Doctor.** `cell doctor --docker-socket` checks Engine API 1.44 or
      newer and cgroup v2.
- [x] **Registry credentials.** `cell registry login HOST --username U
      --secret NAME` names a managed secret. Pulls resolve it in memory and
      send HTTP Basic only to the token realm. This works for both runtimes.
      Not tested against a private Docker Hub repository (no account here).
- [x] **Acceptance.** `scripts/test_docker.py` covers:
      - pull and load
      - run output and exit code
      - a published port
      - logs and exec
      - an interactive session
      - stop and start keeping files
      - daemon restart adoption
      - a killed supervisor
      - restart on failure
      - removal leaving no containers or volumes
      - pruning removing the image from Docker

      `scripts/test_registry_login.py` covers logins with a token realm that
      requires Basic credentials.

Decided along the way:

- Agent sockets in the channel directory are mode 0666 inside a host
  directory that only the worker's user can enter. As in a VM, a root
  application can reach its own agent's ports. That gives it nothing beyond
  its own container, and `runc` is trusted-code isolation anyway (decision 9).
- Docker bind-mounts state paths, so the Cell state directory must be
  visible to the Docker daemon (not a private `/tmp`).
- Isolation is a property of the runtime value for now. Explicit isolation
  reporting comes with gVisor, where one engine can provide two isolation
  levels.

Moved to phase 3: per-runtime capability sets in the node report and
cluster placement (they matter only for enrolled Docker workers).

## Phase 3: Docker parity

`just lint` and `just test` pass (apart from the load-dependent flakes noted
in phase 1, plus `cell-p2p`'s `relay_limits`, which once hung under the full
suite and passes alone). Acceptance on Docker:

- `just test-docker`: 14 checks
- `just test-guest-protocol --runtime docker`, local and `--enrolled`: 8 of 8
  each
- `just test-restricted-network --vm --broker --runtime docker`: 15 checks

Firecracker still passes the guest protocol (local and enrolled) and the
restricted network broker and `--brokered` runs.

- [x] **Restricted egress.** A container with restricted egress keeps its
      attempt's network lease. The restricted proxy also listens on a Unix
      socket in the container's channel directory (channel port 1035), and
      the agent forwards container loopback `127.0.0.1:3128` to it. Proxy and
      broker URLs follow `gateway::proxy_address(runtime)`, and the gateway
      checks broker requests against the address its guests use. The test
      runs without a PID namespace for Docker, because a container's init
      lives in the host's.
- [x] **Public egress, through the proxy.** A container still has no
      network. With public egress, its attempt's lease runs the egress proxy
      in a public mode (`gateway::serve_public`): no grants or accounting,
      any destination the protected resolver allows, from the lease's
      namespace, so the node firewall still blocks metadata, private, and
      node addresses. The application gets the proxy variables
      (`gateway::proxied` decides who is proxied), and loopback bypasses the
      proxy. Only proxy-aware traffic gets out; see "Later" for direct
      access. Brokered egress stays refused on Docker.
- [x] **Volumes.** Docker volumes are Docker named volumes, not host
      directories: a container's root writes files the worker could not
      delete. `cell volume create --runtime docker` creates one through the
      Engine API, and removal waits until no container uses it. Docker volumes
      start root-owned, take no filesystem options, and have no size
      enforcement. The worker refuses a mount whose volume belongs to another
      runtime.
- [x] **Copy.** Copying to or from a running container goes through the
      agent. A stopped container is booted again in file-management mode, the
      same management boot as for VMs, so no Engine archive API was needed.
- [x] **Secrets and the local Cell socket.** Secret environments, ledgers,
      children, and the guest gateway work over the container channel. The
      gateway accepts a container's agent by process identity, because it
      connects as the container's root. Children always run on their
      parent's runtime.
- [x] **Workloads, jobs, restart, autoscale.** These carry the runtime
      through the workload template and run specs, and are exercised by the
      guest protocol suite. Pools start from filesystem templates, which are
      Firecracker-only, so pools stay Firecracker-only with templates.
- [x] **Cluster.** A prepared Docker image is a `prepared.json` naming its OCI
      archive by content, so the cache, pruning, and cluster transfer handle
      it like a VM image. Preparation needs no Docker; the worker that runs a
      container loads the archive into its own Docker on first use.
      `cell worker --docker-socket --guest-assets` enables Docker on an
      enrolled worker. With Docker configured, the Firecracker binaries are
      optional, so a host without KVM can be a Docker-only worker that
      reports only `docker`.

      Per-runtime capability sets were not needed: `Runtime::validate`
      refuses Docker specs with features Docker lacks before placement, and
      every capability placement checks applies to both runtimes.
      `just test-crawler-swarm --runtime docker` passes local and with
      `--kill-worker`, local and `--enrolled`. The crawler passes the proxy
      to Chromium itself.
- [x] **Resource accounting.** Docker containers count `cpu` and `memory`
      in admission like VMs, with their own supervisor overhead (done in
      phase 2). `writable_mib` is not enforced for Docker for now.

## Later (designed for, not built in this batch)

- **Direct public egress for Docker**, for traffic that ignores proxy
  variables (raw TCP, UDP). It needs firewall rules for the container's
  traffic that block metadata, private, and node addresses. On Docker's
  bridge those live in the host's network namespace, which a non-root worker
  cannot change. Options: a root-owned helper owning a Cell bridge network
  and its nftables table, or a per-instance network holder container with
  `NET_ADMIN` that the application container joins. Brokered egress on
  Docker can follow, as public mode plus broker routes.
- **A private Docker Hub pull.** Registry logins are built and tested against
  a local registry that requires a login (`just test-registry-login`). An
  anonymous pull from Docker Hub works: `docker.io/library/busybox:latest`
  pulls through Docker Hub's token service, resolves its multi-platform
  index, loads into Docker, and runs. A private pull with a login needs a
  Docker Hub account and a private repository.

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

- [x] Phase 1 has landed with no behavior change and all Firecracker
      acceptance runs passing.
- [x] `just test-docker` passes, and the guest protocol suite passes with
      `--runtime docker`, local and enrolled.
- [x] The restricted network suite passes with `--runtime docker`.
- [x] Registry logins work for both runtimes against a registry that
      requires a login.
- [x] Public egress works on Docker, and the crawler swarm passes with
      `--runtime docker`, local and enrolled, with a crawler killed.
- [x] A spec that asks a runtime for an unsupported feature, such as
      brokered egress on Docker, is refused at the API with a clear error,
      and placement never sends a spec to a worker without its runtime.

A real Docker Hub private pull is in "Later" above: it needs an account and
a private repository.
