# Cell: application compute from one machine to a cluster

Research date: October 17, 2026.

This plan develops the proposal in [docs/idea.md](docs/idea.md). Implementation
status and verified scope are tracked in [README.md](README.md) and the linked
verification reports. The first alpha checklist is tracked in [todo.md](todo.md). Unfinished work is tracked in the
[open qualification checklist](#open-qualification-checklist). Command and configuration examples describe the target
interface unless the corresponding milestone records implementation evidence.

## 1. Product direction and feasibility

Cell is a general application runtime and orchestrator with a simple CLI. Its first useful capability is running an application in a Firecracker microVM with an experience comparable to `docker run`. Remote control and clustering extend that experience later. The same tool should eventually manage an owned server from a laptop and expose selected services through that server.

The progression is:

1. Run and manage applications on one machine.
2. Describe services and jobs declaratively on that machine.
3. Control one remote server through the same CLI, initially over SSH.
4. Add workers and schedule those workloads across machines.
5. Add shared workspaces, reverse tunnels, autoscaling, checkpoints, and alternative runtimes when justified.

AI agents are one workload category. They should not determine the primary terminology, default lifetimes, storage behavior, or architecture.

"Universal compute" means a common way to run different applications and workload types. Support starts with ordinary Linux applications on CPU workers. Other operating systems, architectures, devices, and isolation mechanisms require explicit extensions.

### Initial boundaries

| Concern | Decision |
|---|---|
| Workloads | Ordinary Linux applications, interactive commands, background services, and finite jobs |
| Runtime | Firecracker first |
| Compute host | Linux x86-64 with KVM, systemd, cgroup v2, and local storage |
| Operators | One trusted operating team |
| Application code | Trusted for the diagnostic alpha; potentially hostile code requires later containment qualification |
| Networking | Local networking first; operator-provided private routed host network for clusters |
| Storage | Retained instance files and named local volumes |
| Cluster availability | One durable controller initially |
| Later capabilities | Remote contexts, host SSH, dynamic shared workspaces, reverse tunnels, packaged nodes, other runtimes, snapshots, replicated storage, autoscaling, additional architectures |

The operator model, private cluster network, and managed local volumes reflect choices made during planning. OCI input, the guest disk arrangement, and implementation libraries are technical recommendations. Validate those recommendations through the milestones below.

A useful implementation is feasible. The substantial work lies around Firecracker: image preparation, guest initialization, networking, persistent state, process supervision, and recovery.

The local runtime must be independently useful before clustering begins. A reliable local release is a months-scale systems project; a cluster pilot adds further months. This is a planning estimate, not a measured delivery forecast. Revise it after the first complete application workflow.

The first alpha centers on `cell run`, ordinary instances without default session
timeouts, automatic image preparation, and local volumes. It also packages the
existing local service, finite-job, and SSH-control workflows. The
[alpha contract](docs/alpha.md) defines the supported starting configuration.
Cluster commands remain an experimental preview. A proxy, cluster enrollment,
and distributed scheduling are not prerequisites for local use. Independent
physical-host qualification and the full pilot fault matrix remain separate gates.
Public reverse tunnels, dynamic shared workspaces, and snapshot acceleration follow
this alpha. Keep the CLI, target selection, and host execution separate.

A future storage use case is a parent instance reading the outputs of many isolated child instances while those children write. The parent must be able to attach at least 32 workspaces, discover new ones after boot, and change attachments without restarting. Total child count, running-child concurrency, and mounted-workspace count are independent limits. This requires a shared-filesystem contract beyond the initial local block volumes; it does not require turning cell into an agent framework.

## 2. User experience and packaging

### The first workflow

The CLI should make these interactions possible:

```sh
cell up

cell run --name web -d -p 8080:80 nginx:stable
cell ps
cell logs -f web
cell exec -it web -- sh

cell stop web
cell start web
cell rm web

cell run --rm alpine:latest echo hello
```

`cell up` performs documented, idempotent local setup and starts the local service. Privileged setup must be explicit in installation instructions. Routine commands communicate with the installed service through a protected Unix socket. Access to that socket grants administrative control over cell workloads.

The first launch can take time to download and prepare an image. Show distinct progress for resolving, downloading, preparing, booting, and starting the application. Failures identify the stage and retain enough information for diagnosis.

| Operation | Behavior |
|---|---|
| `run` | Create an instance and launch its application |
| `run -d` | Return after successful process launch; application readiness is a separate condition |
| `run --rm` | Remove instance-owned writable storage after execution ends |
| `stop` | Signal the application, allow a grace period, then terminate the VM |
| `start` | Cold-boot the instance using its retained writable storage |
| `restart` | Stop, then start |
| `rm` | Remove a stopped instance and its instance-owned storage |
| `exec` | Start another process in a running instance |
| `logs` | Read bounded output, including retained output after exit |
| `cp` | Transfer files between the client and instance |
| `inspect` | Explain configuration, placement, current state, and failure reasons |

Stopping releases VM memory. Starting does not restore process memory, open connections, or terminal sessions. The configured main application defines a run attempt's lifetime. When it exits, the agent records the result and shuts down the VM, including background processes. Restart policy decides whether another attempt begins.

Foreground execution forwards signals and terminal resize events and returns the application exit status when known. Disconnection and unknown outcomes remain distinguishable from application failure. A transport disconnect alone does not cancel execution.

Use familiar Docker vocabulary where behavior matches. Document deliberate differences instead of promising command-for-command compatibility. Docker's lifecycle and storage behavior provide a useful reference. [Docker run documentation](https://docs.docker.com/engine/containers/run/)

### Packaging options

| Input | Advantages | Costs | Decision |
|---|---|---|---|
| OCI application image | Existing registries, build tools, and application ecosystem | Requires conversion and a cell-managed guest environment | Primary input |
| Bootable VM image plus kernel | Direct control over the operating system | Users must manage boot, guest integration, and compatibility | Later advanced input |
| New cell-specific build format | Complete control over packaging | Creates another build ecosystem before the runtime is useful | Defer |

Recommend OCI images as the first application format. This follows from reuse and user experience; the original idea did not establish a packaging requirement.

An OCI image describes application files and process configuration. It is not a bootable microVM. Firecracker needs a kernel and suitable backing disks. Cell supplies that missing environment. [OCI image configuration](https://github.com/opencontainers/image-spec/blob/main/config.md), [Firecracker getting started](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/getting-started.md)

The default path is:

```text
OCI reference
    -> resolve immutable digest
    -> fetch and verify layers
    -> prepare application filesystem
    -> combine with cell guest runtime
    -> cache prepared artifacts
    -> launch instance
```

Users do not need a template-building step before `cell run`.

Provide `cell pull` to prepare images ahead of time and `cell image import` for OCI archives produced by existing build tools. Do not initially implement Dockerfile builds or require access to a Docker daemon.

### Image compatibility contract

Support the application behavior needed by common images:

- Entrypoint and command arguments.
- Environment variables.
- Working directory.
- User and group.
- Stop signal.
- File permissions, ownership, links, and layer deletions.

Resolve a tag once for each instance creation or deployment revision. Store the resulting digest. Starting an existing instance does not silently pull a newer image.

Image inspection now reports the source reference, selected digest, resolved
platform, preparation outcome, prepared identity, and referenced cache usage.
It distinguishes the requested platform from a validated selection and cache
presence from retained success. Preparation IDs remain inspectable after
pruning removes aliases. [Inspection acceptance](verification/image-inspection.md)
covers ordinary and damaged cache metadata with bounded reads.

Image and registry failures now retain typed categories alongside their human
diagnostic. Older records and text-only guests remain `unclassified`, and a
category never grants permission to repeat uncertain execution. Instance
launch errors report the original attempt's startup stage; ordinary application
exits retain their actual status. [Diagnostic acceptance](verification/image-diagnostics.md)
covers invalid input, unavailable content, incompatible images and bundles,
conversion failure, quota exhaustion, deadline enforcement, and legacy replay.

The implemented platform profile maps Linux `amd64` to the `x86_64` guest.
It accepts an absent CPU variant or `v1` and no mandatory OS features, checking
both index descriptors and image configurations. Unsupported siblings are
skipped; selection must leave exactly one supported image. Registry resolution
runs before layer download and builder admission. Local archive inspection
runs inside the disposable builder before layer application or application VM
creation. Keep that parsing boundary when rejecting unsupported local inputs.
[Platform verification](verification/platform-selection.md) records the decoder
correction, preserved selection policy for saved pulls, and native upgrades.

Cell configuration explicitly controls published ports, volumes, health checks, and resource limits. Image metadata must not silently grant host devices, host networking, or privileged access. Unsupported architecture or runtime requirements fail before boot. General OCI support is not full Docker compatibility.

### Preparation and storage implementation

Use a cell-controlled kernel and small guest runtime. Keep application files separate from management binaries so that distroless images work without modification.

The initial disk arrangement is:

- Read-only application filesystem.
- Private writable instance disk.
- Optional named volume disks.

Use OverlayFS inside the guest to combine application files with the private writable layer. Put its upper and work directories on the private ext4 disk. This avoids requiring btrfs or reflink support on the host. [Linux OverlayFS documentation](https://docs.kernel.org/filesystems/overlayfs.html)

Enable the OverlayFS inode index so that copying a lower-layer file into the
writable layer preserves its hard links. The pinned guest formatter also needs
the timestamp patch in `flake.nix` to copy nanoseconds into ext4 extended
inodes. These corrections first used recipe `ext4-6`. The current `ext4-8`
recipe validates metadata before unpacking and rejects unsupported
attributes, file types, and timestamp values. Its internal streaming reader uses
published tar header types and handles binary PAX records by byte length without
a vendored dependency. Older prepared images retain their original
runtime and filesystem. See [metadata policy and verification](verification/metadata-policy.md)
and the [formatter correction](verification/filesystem-metadata.md).

Perform OCI unpacking in a disposable builder microVM using pinned existing tooling such as `umoci`. It runs automatically during image preparation and receives no cluster secrets. The host fetches blobs; the builder interprets their filesystem contents. Ship a trusted builder guest with the release so that preparing the first application does not depend on preparing the builder itself.

OCI layers require correct whiteout, ownership, hardlink, and metadata handling. Avoid implementing a new layer extractor as an early project. Bound expanded size, file count, disk usage, and preparation time. [OCI layer specification](https://github.com/opencontainers/image-spec/blob/main/layer.md), [umoci](https://github.com/opencontainers/umoci)

Cache prepared artifacts by a fingerprint incorporating the application digest, guest-runtime version, architecture, and materialization format. Cleanly unmount the builder's output and stop the builder before hashing and publishing its disks. Publish completed artifacts atomically. Never reuse partially prepared output.

Downloads and builds have bounded concurrency. Cache collection excludes active instances, reserved artifacts, and in-progress preparation. Private-registry credentials stay outside reusable guest images.

The local daemon admits two image builders by default, configurable through
`--builder-concurrency 1..=4`. Active and uncertain preparations retain memory
and temporary-disk reservations. Identical uploads share an operation; different
encodings of the same image share its exclusive materialization lock. A lower
limit on controller restart preserves existing builders and delays new work.
See [concurrency acceptance](verification/builder-concurrency.md).

Share application, builder, file-management, and provisioning reservations
across admission paths. Count future private-disk allocation separately from
backing files that already consume free space. Preserve unknown owners and
512 MiB of headroom, refresh reservations before decisions, and fail new
admission when ownership cannot be inspected. Existing stop and replay paths
must remain usable. See [shared-admission qualification](verification/builder-admission.md).

Serialize new artifact-upload admission through the same controller. Transfer
its future-byte promise into the blocking allocation task, then preallocate the
entire staging file before releasing that promise. Cached content needs an
atomic GC pin and checksum verification, followed by hash-only reception of
incoming bytes. It must remain reusable when new allocations are blocked.
Keep the node state lock until cancelled or timed-out allocation tasks finish.
See [upload admission](verification/upload-admission.md). Registry source
acquisition participates in the same admission model with a full 2 GiB disk
promise and 256 MiB host memory reservation per active worker. Include service
publication memory, preserve committed selections while queued, and retain
budgets until actual thread termination. Keep archive pins through the join
and persistence of the pull's archive, then retain that durable GC root until
preparation accepts it.
Graceful replacement must hold the state lock through cancellation and joins;
an upgrade from a controller with detached workers must wait for process exit.
See [registry admission qualification](verification/registry-admission.md).

Track the host scratch formatter independently of the VMM. Each invocation has
a 60-second execution budget; controller recovery must terminate a recorded
formatter before collecting its disks after supervisor loss. An unobserved
spawn remains uncertain and retains its reservations. The VMM execution budget
remains 180 seconds. New preparations also have a 300-second total worker
budget, enforced by an independent parent process. It covers allocation,
synchronization, hashing, publication, and worker completion. Controller
restart preserves the original deadline. The parent reaps the worker and
all descendants before authorizing cleanup; loss of that parent leaves an
unknown outcome with resources retained. Uploads, registry acquisition, and
queue admission have separate lifetimes. See [pipeline supervision](verification/builder-pipeline.md)
and [formatter verification](verification/builder-formatter.md).

Import request IDs retain terminal outcomes. Controller replacement adopts a
surviving worker and VM. Replaying a failed import returns its original failure;
a fresh request can retry known failed work and reuse only fully committed
content. Losing the lifetime guard leaves an unknown outcome with ownership
retained. [Preparation interruption verification](verification/preparation-recovery.md)
covers transfer, actual layer application, nine worker boundaries, publication,
and partially completed cleanup under this contract.

Application private-disk formatting needs the same ownership discipline. Use a
fixed helper with a durable PID gate and parent-death termination before native
`mkfs.ext4`, with a 60-second invocation budget and explicit stop handling. Keep
the disk claimed until the formatter is reaped. After supervisor loss, reread
its final receipt before releasing a reservation, and retain an unknown spawn
without a durable PID. Refuse migration of untracked legacy preparation before
changing either database. This budget does not limit application runtime. See
[private-disk ownership](docs/disks.md#private-disk-formatting) and
[formatter qualification](verification/application-formatter.md).

### Managed local volumes

The selected first-release storage model includes named volumes:

```sh
cell volume create app-data --size 10GiB

cell run --name app -d \
	--mount volume=app-data,target=/data \
	ghcr.io/example/app:1
```

Volumes are cell-managed disk files attached as guest block devices. Firecracker supports file-backed block devices, making this a direct integration path. [Firecracker design](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/design.md)

| Storage | Lifetime |
|---|---|
| Prepared image | Immutable cache, removable when unreferenced |
| Instance writable layer | Survives stop/start; removed with the instance |
| Named volume | Survives instance removal; removed explicitly |

Named volumes start empty. Do not initially copy image-directory contents into them automatically.

Allow only one attached VM per local block volume, including read-only consumers. Serialize attachment and hold ownership until the previous VM is confirmed stopped. A read-only ext4 mount in another VM is not a safe live view of a writer's filesystem: the guests have independent filesystem caches and no shared coherency protocol. Mount volumes only inside guests. A stopped instance releases attachment ownership while retaining its configured volume references. Reject deletion of a volume still referenced by an instance.

Local persistence is not replicated persistence. A volume can survive process restarts and host reboots if its disk survives, but host or disk loss can destroy it. Cluster scheduling respects its owning node.

Defer live host-directory mounts. File copy covers the initial transfer workflow without introducing a shared-filesystem service. File operations on stopped instances use a temporary management guest with exclusive disk ownership. The host never mounts the application filesystem to implement `cp`.

Initial local volume attachments are configured before boot. Changing them requires stopping the instance. Keep this restriction specific to the local block backend. Future shared workspaces have separate attachment and consistency rules, described below; do not promise that an existing ext4 disk can become a live shared filesystem without an explicit data migration.

## 3. Architecture and operational contracts

### Complete local operation

| Component | Responsibility |
|---|---|
| CLI | User commands, target selection, configuration, progress, and attachment |
| Controller | Desired state, durable operations, placement, and reconciliation |
| Worker | Local admission, instance supervision, guest communication |
| Privileged helper | Restricted host networking, disk, cgroup, and jailer operations |
| Guest agent | Application launch, exec, signals, files, and port forwarding |
| Proxy | Cluster ingress and remote attachments, later extended to a standalone tunnel relay |

On one machine, the controller and worker run together behind one local endpoint. Their responsibility boundaries remain separate, but users do not configure a cluster.

Use the same durable state and reconciliation rules in local and distributed operation. Avoid a disposable local implementation that later needs replacement.

Keep KVM and host-privilege checks in the compute-worker startup path. A client, controller, or relay does not need KVM. Keep the client build independent of Linux host-management code so that later clients can control Linux workers from other operating systems. Cross-platform client packaging is a later milestone, not a condition for the first local release.

```mermaid
flowchart LR
    CLI[CLI] --> C[Controller]
    C --> DB[(Desired state)]
    C --> W[Worker]
    W --> J[(Local journal)]
    W --> H[Privileged helper]
    H --> S[Independent VM supervisor]
    S --> F[Firecracker and jailer]
    W -->|vsock| G[Guest agent]
    F --> G
    G --> A[Application]
    U[Application client] -->|Published port| W
```

The host executable supports roles such as `cell node`, `cell control`, and eventually `cell proxy`. `cell up` starts the local arrangement. `cell scaler` follows manual orchestration.

### Core types

| Type | Purpose |
|---|---|
| Image | Application input and resolved digest |
| Prepared image | Cached runtime-specific boot artifacts |
| Instance | User-visible execution environment, configuration, and writable storage |
| Run attempt | One boot and application execution within an instance |
| Volume | Independently owned storage with explicit backend, location, and access capabilities; initially exclusive local block storage |
| Service | Desired continuous operation and replica count |
| Job | Finite execution with explicit completion and retry policy |
| Node | Worker identity, capabilities, and capacity |
| Operation | Observable asynchronous change |
| Context, later | Client-side connection settings for a local daemon, remote daemon, or cluster controller |
| Tunnel, later | An authorized relay endpoint bound to one connector and destination |
| Workspace, later | A managed shared-filesystem volume with one writer and multiple readers, independent of instance root disks |
| Volume attachment, later | A desired mount binding a volume to an instance, target path, and access mode, with attempt-specific observed state |

An instance can have multiple run attempts across stop/start cycles. A service can replace an instance with a new one. Those are different events. Keep instance IDs, attempt IDs, workload revisions, and node boot identities distinct.

Implement explicit `cell start INSTANCE` before named-volume acceptance. Starting
a retained instance preserves its ID, pinned image, launch configuration, and
writable disk, and allocates a new attempt. Confirm termination and cleanup of
the preceding attempt and any temporary management guest before admitting the
new one. A repeated start request keeps its original operation and attempt,
including after a later stop or start. Retain prior attempt outcomes and logs
until explicit instance removal, which collects every owned attempt. Starting
does not resolve a mutable image name again or imply an automatic restart policy.

A context selects an authority; it does not enroll a node or make the laptop part of a cluster. Tunnel connectivity does not grant workload scheduling or host-shell authority. Add these types when implementing their milestones, while preserving those boundaries in the initial API.

A future runtime interface exposes actual supported capabilities. An instance requiring microVM isolation must never silently fall back to a container.

Storage capabilities distinguish exclusive block attachment, live filesystem sharing, dynamic attachment, and durability. In the first implementation, validate the one supported backend explicitly. Add workspace and attachment resources with the shared-storage milestone, rather than building an unused storage plugin framework now. Neither the public API nor scheduling should assume every future volume is a boot-time virtio disk.

### Durable state and API

Use SQLite for desired state and operations. Keep a separate worker journal so that worker recovery does not depend on the controller being reachable.

Persist intent before side effects. Reconciliation resumes unfinished work after crashes. Deletion records remain until owned resources are confirmed removed.

Expose a versioned API used by the CLI. Mutations return resource and operation IDs. CLI commands wait when appropriate and support asynchronous use. Include:

- Idempotent creation requests.
- Revision checks for updates.
- Structured failure reasons and startup stages.
- Explicit unknown execution outcomes.
- Separate desired and observed states.

Use a protected Unix socket locally. Keep the versioned API independent of transport so it can later run over an SSH connection to that socket. Add authenticated TLS endpoints for cluster operation. The current implementation uses bounded, versioned JSON over mTLS HTTP for internal messages and HTTP JSON for the user-facing API. Attachment channels use HTTP upgrades and the existing guest stream protocol, with bounded buffers and backpressure. Stream chunks do not enter the control database.

Resource identifiers are resolved by the selected daemon. Client-side file imports transfer bytes explicitly; API requests must not assume that client paths exist on the server. Probe protocol versions and capabilities on connection, and reject unsupported requests before mutation. Connection loss does not silently fall back to a local daemon or replay an uncertain command under a new identity.

Use SQLite WAL on local storage, with short transactions and serialized writes. Do not put the database on a shared network filesystem or treat it as controller HA. [SQLite WAL documentation](https://www.sqlite.org/wal.html)

Keep initial implementation modules in the existing Rust workspace. Turn `cell-cli` into the host executable and keep domain, control, worker, runtime, images, and networking modules in `cell`. Add protocol and guest-agent crates when needed. Tokio, serde, clap, tracing, SQLx, rustls, and tonic/prost are the recommended foundations. Pin dependencies in the lockfile. Avoid a large plugin framework before a second runtime exists.

### VM supervision

Each VM must survive an unrelated worker-daemon restart.

Use an independent systemd service containing a small supervisor and the jailed Firecracker process. The supervisor tracks process exit and bounded output. The worker discovers those services after restart. Systemd service ownership and restart settings must not kill VMs merely because the worker restarts. [Systemd service documentation](https://github.com/systemd/systemd/blob/main/man/systemd.service.xml)

Use distinct sockets for the Firecracker API and guest vsock connection. Confirm guest-agent readiness instead of sleeping for a fixed interval.

Recovery checks:

- Instance and attempt identity.
- Host boot identity.
- Actual systemd service and process identity.
- Owned disks, sockets, cgroups, and network resources.
- Whether application execution is known, stopped, or uncertain.

Do not trust a saved PID alone or resurrect an old execution merely because a disk exists. Automatic restart follows recorded restart policy. The VM service itself does not independently restart application attempts.

Use upstream Firecracker and matching jailer binaries, initially validating against v1.17.0, the release checked during research. Do not embed or fork the VMM. Package the guest kernel, agent, builder, and runtime artifacts with checksums and a tested compatibility manifest. [Firecracker release](https://github.com/firecracker-microvm/firecracker/releases/tag/v1.17.0), [jailer requirements](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/jailer.md)

### Guest interaction

The guest runtime initializes filesystems, mounts volumes, launches the configured application, reaps children, and forwards signals. Exec, terminal, file, and port operations use a versioned protocol over vsock.

Later, negotiate dynamic filesystem-mount support through this protocol. Reconcile each attachment against the current run attempt and the application's mount namespace. A guest-reported mount is functional status, not proof of access control; the storage service must enforce workspace permissions independently.

Command creation has a stable request ID. Losing the response after process creation must not cause a second process launch when the client retries. When execution cannot be established after recovery, report uncertainty rather than silently rerunning it.

Keep bounded output with offsets and an explicit truncation signal. Reconnection can retrieve retained output without pretending that discarded output is still available.

Guest root may compromise the agent. Treat its replies as untrusted input. Host authorization, resource enforcement, and cleanup cannot depend on guest cooperation.

### Networking

Local applications need practical port publication before cluster ingress exists:

```sh
cell run -p 8080:80 IMAGE
cell run -p 127.0.0.1:8080:80 IMAGE
```

An omitted bind address defaults to loopback. External exposure requires an explicit address. Reserve published host ports before launch and report conflicts without leaving a partially created VM.

Forward published TCP connections through the worker and guest agent over vsock to a declared guest port. This supports HTTP and other TCP applications without giving guests routes into the host network. Defer UDP publication. Forward only declared destinations; the guest connection API must not become an arbitrary host-network proxy.

Firecracker's host Unix-socket to guest-vsock transport supports this management path. [Firecracker vsock documentation](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/vsock.md)

For ordinary applications, default to public-internet egress with protected destinations blocked. Provide `--egress none` for isolated execution. Omit the guest network device when both public egress and private attachment are absent; exec and published ports continue over vsock.

Private application networking has its own attachment and permission contract.
Create a network with immutable service identities and declared TCP ports, then
attach instances with explicit provided ports and caller permissions. Membership
alone grants no access. Network-scoped DNS names resolve to stable synthetic
addresses; an address cannot bypass the port policy or be reassigned after name
reuse. Private attachment works with either public egress policy.

The namespace gateway asks its host worker to authorize every new connection.
For enrolled workers, application bytes travel directly between the workers'
advertised ingress endpoints over mTLS. Both ends consult current controller
authority. Plans expire after five seconds and carry both worker sessions,
controller epoch, service identity, source instance and attempt, destination
instance and attempt, and TCP port. Old sessions, revoked permissions, stale
attempts, and expired plans cannot authorize a new connection. An owning worker
checks its live supervisor and VMM before authorizing the first connection from
a job, independently of delayed controller observations.
During a rollout, candidates may use their allowed dependencies, while only the
current bound replicas receive traffic. Promotion revokes new connections from
the old replica before its VM is stopped.

Controller loss denies new private connections. Established connections may
continue within the existing connection, buffer, idle, and lifetime limits.
Daemon recovery adopts live attempts by boot and process identities. Inspection
shows retained membership, permissions, backend readiness, and bounded denial
categories without credentials.

The current qualification covers standalone local workloads and workloads on
directly connected enrolled workers. The controller's embedded standalone
runtime has no advertised worker ingress endpoint, so mixed connections between
that runtime and enrolled workers are outside these two qualified topologies.
Run communicating cluster workloads on enrolled workers.

Future shared storage must also work under `--egress none`. Prefer an authorized storage channel over the existing vsock transport. A backend requiring guest IP networking needs an explicitly isolated storage-only network and a revised capability contract, not an implicit exemption granting access to host or cluster networks.

Public egress uses a per-instance network namespace, TAP device, NAT, and host firewall rules. Block host management, cluster endpoints, private and link-local ranges, metadata endpoints, and guest-to-guest traffic. Block IPv6 until equivalent enforcement exists. Validate guest packet sources and handle DNS through a constrained resolver. Apply filtering to actual destinations, including those returned by DNS.

Access to private external services requires an explicit operator-defined egress policy. Do not implicitly trust the LAN. Domain allowlists are a separate feature, not a property of public egress.

Firecracker delegates network filtering to the host. [Production host guidance](https://github.com/firecracker-microvm/firecracker/blob/main/docs/prod-host-setup.md)

### Security and resources

Trusted operators do not imply trusted applications. The first usable release needs:

- Jailer and default seccomp filtering.
- Restricted privileged-helper requests.
- Host CPU, memory, disk, network, and log limits.
- Bounded guest-protocol messages and streams.
- No host mounting of guest-modified filesystems.
- No automatic extraction of downloaded guest archives.
- Secrets excluded from images, logs, and reusable artifacts.
- Resource admission that preserves host headroom.

The privileged helper accepts typed requests for cell-owned resources. It does not accept arbitrary shell commands, host filesystem paths, or caller-selected executables. Keep network-facing components unprivileged.

Use conservative admission initially, without memory overcommit. Account for guest memory and host overhead separately. Preallocate writable disk capacity rather than admitting work based only on sparse-file size. Keep spare space for journals and cleanup. Bound serial output as well as application logs.

Default to one vCPU, 512 MiB guest memory, and a 2 GiB instance writable disk. Keep these configurable and validate them with representative applications. No default TTL applies. Explicit timeouts are available for finite work and temporary environments, with enforcement outside the worker daemon's lifetime.

## 4. Orchestration and cluster evolution

### Declarative workloads on one machine

Provide a compact TOML definition:

```toml
name = "api"
kind = "service"
image = "ghcr.io/example/api:1"
replicas = 1
publish = ["8080:8080"]

[resources]
cpu = 1
memory = "512MiB"

[readiness]
kind = "http"
port = 8080
path = "/health"
```

Use `cell deploy` for declarative workloads. Avoid separate configuration formats for local and cluster deployment.

A service maintains desired replicas and applies readiness before routing. A job runs to completion and reports its exit result.

Service updates create new instances from immutable revisions. Default to one-at-a-time replacement, at most one extra instance, and no planned loss of healthy capacity. Insufficient capacity produces a visible blocked rollout. Failed readiness leaves healthy old instances serving. Rollback deploys an explicit prior revision.

Local stateful services using an exclusive block volume require a stop-before-start update strategy. Do not apply stateless rolling updates to them. A service using one named writable volume cannot scale that volume to multiple simultaneous replicas. Future shared-workspace readers do not acquire writer rights through a service scale operation.

Jobs do not retry uncertain outcomes by default. Retries are explicit because application side effects can happen before the worker loses contact.

### Remote control of one server

After the local release, make a remote standalone daemon a normal CLI target. This needs neither a scheduler nor cluster membership. Docker already demonstrates a Unix-socket daemon reached through SSH contexts; cell can use the same transport principle with its own API. [Docker remote access](https://docs.docker.com/engine/security/protect-access/)

[SSH contexts and explicit loopback forwarding](docs/remote.md) are now implemented.
The client keeps target selection separate from node state and streams API
requests through a fixed, versioned remote helper. [Diagnostic verification](verification/remote.md)
uses real OpenSSH and independent daemon stores. Qualification on two separate
machines remains a release acceptance gate.

The proposed workflow is:

```sh
# On the owned server, after installing cell.
cell up

# On the laptop.
cell context add vps --endpoint ssh://operator@server.example
cell --context vps run --name web -d -p 8080:80 nginx:stable
cell --context vps ps
cell --context vps logs -f web
cell --context vps exec -it web -- sh
```

The explicit context flag overrides a saved active context; the initial context is local. Always show the selected remote context in human-readable status and error output. Commands must not change targets automatically when a connection fails.

Use the system OpenSSH client rather than implementing SSH. Honor SSH host configuration, identity selection, and host-key verification. Connect a fixed remote cell transport helper to the remote Unix socket. Serialize API requests through that connection rather than interpolating workload arguments into remote shell commands. The remote login account must already have permission to access the socket. Do not enable agent forwarding or automatic privilege escalation as a requirement.

SSH authenticates the operator connection. Cell still validates requests and applies its workload policies. Installation is explicit and separate from connecting. An ordinary `run` command does not install software or change SSH server configuration.

`cell --context vps run -p 8080:80` binds a port on the VPS, with the existing loopback default. It does not bind the laptop's port. Add an explicit local forwarding command for reaching a remote workload from the laptop:

```sh
cell --context vps forward web 8080:80
```

That command binds laptop loopback and forwards to the selected instance port. It requires attachment authorization and cannot select an arbitrary remote host destination. Imports and `cp` transfer data between the invoking client and selected server; named volumes remain on that server.

### Host SSH and packaged nodes

Keep host access distinct from guest access. A later `cell ssh operator@server.example` delegates a host session to OpenSSH, while `cell --context vps exec web -- sh` opens a process inside the application VM. A host SSH session can work without a cell daemon. A guest shell does not require running `sshd` in every image. OpenSSH already provides host authentication, terminal sessions, and local and reverse forwarding. [OpenSSH manual](https://man.openbsd.org/ssh)

Recommend installing the native cell executable and systemd services on the VPS first. A preconfigured VPS image can later package the same installation. An OCI-packaged worker is a different deployment option from an OCI application image: it needs explicit access to host KVM, networking, cgroups, durable state, and the supervisor or privileged helper. It cannot be treated as an ordinary unprivileged cell workload.

Do not make a worker depend on its own managed microVM for startup. A node inside a VM introduces nested virtualization and another recovery boundary. Qualify that deployment separately instead of using it as the initial installation method.

A VPS with SSH access is not necessarily a Firecracker worker. The provider must expose usable virtualization capabilities and `/dev/kvm` to the VPS. `cell doctor` must test KVM access and VM creation, not infer support from the server's operating system. A server without KVM can still provide SSH access, control-plane services, or a tunnel relay. [Linux nested KVM documentation](https://docs.kernel.org/virt/kvm/x86/running-nested-guests.html)

### Additional workers

Promote an existing local controller into a cluster controller while preserving resource identities and state. Add enrollment and advertised private endpoints.

Use:

- One controller with SQLite.
- Worker-local journals and storage.
- mTLS identities and role-scoped enrollment.
- A scheduler with transactional resource reservations.
- A proxy for stable service ingress.
- Manual scaling before autoscaling.

Joining a worker must not merge an unrelated standalone controller database. Require an empty worker or an explicit export-and-recreate workflow.

Cluster placement filters architecture, runtime capabilities, labels, capacity, and volume location. Prefer spreading replicas across hosts, then cached-image locality. Workers perform a final local admission check after controller reservation.

A local volume pins its instance to its node. Node loss makes that workload unavailable until storage returns or the operator restores it. Stateless services can be replaced elsewhere.

Workers and proxies require controller connectivity. Proxies also need to reach worker data endpoints. Private application services additionally require direct worker-to-worker ingress reachability; placements require the advertised private-service capability and endpoint. Publish immutable prepared artifacts through an authenticated controller-managed store initially, with digest-verified worker caches. Cached execution can continue during controller failure; uncached preparation and downloads may be unavailable.

Shared workspaces later add an explicit worker-to-storage-service connectivity requirement. Scheduling checks backend reachability and storage capacity as well as compute capacity. Cross-node access does not imply replicated storage or automatic storage failover; a workspace can remain dependent on one storage node.

Nomad's separation of servers, clients, and scheduling is useful reference material for this stage. [Nomad architecture](https://developer.hashicorp.com/nomad/docs/architecture)

### Cluster access and traffic

Bootstrap a cluster identity once. Use single-use, short-lived, role-scoped enrollment credentials and renewable node certificates. Local socket permissions do not replace authentication for remote endpoints.

The controller authorizes changes and attachments. Application traffic and terminal streams flow through the proxy and worker, without passing through the controller. Bind attachment capabilities to the instance, run attempt, action, and expiry. Keep credentials out of URLs and logs.

This cluster path is separate from controlling a single server over SSH. A standalone daemon can carry its own attachment streams. Likewise, using a public relay does not relax the initial private-network requirement for controller-worker communication.

Apply route revisions monotonically. During controller outages, proxies may serve cached public routes while worker health checks pass. New authorization and routing changes remain unavailable. Do not promise immediate revocation at a disconnected proxy.

Keep human operators as administrators initially. Public tenant accounts and fine-grained tenant authorization are separate scope. Store managed secrets encrypted with a host-protected key separate from the database and inject them after guest boot.

The worktree implements [encrypted secret management](docs/secrets.md), immutable
revisions, replay-safe updates, and explicit external daemon keys. Run and
workload inputs retain immutable environment references. Enrolled workers fetch
values over mTLS for their current accepted and acknowledged command. A private
inherited socket binds resolved values to the accepted instance and attempt; the
supervisor injects them only after guest readiness. The source installer accepts
an explicit external controller key path for releases declaring that capability.
Declarative runs now have source-level checks for OCI image-default replacement,
reference updates and rollback, two-worker placement, and preservation of pending
attempts while the controller key is unavailable.
Pinned SSH contexts also have actual binary secret-management, lost-reply replay,
host-key refusal, and remote microVM acceptance without a client encryption key.
Separate protected key and catalogue backups now pass functional restoration
checks in RAM, including accepted-history recovery and a post-restore microVM.
Jailed-service delivery and controller key reconfiguration remain unfinished;
physical backup durability and a new installed archive are not qualified. Ordinary
environment values do not receive these protections. See
[the verification scope](verification/managed-secrets.md).

### Reverse tunnels through an owned server

Add ngrok-style forwarding as a later capability of `cell proxy`. A connector next to an application opens an authenticated outbound connection to a reachable relay. Requests arriving at the relay travel back through that connection. This supports applications behind NAT without making their machines cluster workers. Ngrok documents the same general outbound-agent pattern. [ngrok agent architecture](https://ngrok.com/docs/gateway/agent)

```mermaid
flowchart LR
    Browser[Browser] -->|HTTPS| Relay[Cell proxy on owned VPS]
    Connector[Connector on laptop or private server] -->|Outbound authenticated tunnel| Relay
    Relay -. Requests over established tunnel .-> Connector
    Connector --> App[Local application or declared instance port]
```

There are two useful destinations: a declared port of a cell instance, and an explicitly registered local TCP address such as `127.0.0.1:3000`. The second supports existing applications without requiring them to run in a microVM. The connector owns destination resolution and connects from its machine. The public client supplies neither an upstream address nor a host path.

A proposed later command is:

```sh
cell tunnel http --relay https://relay.example.com \
	--local 127.0.0.1:3000
```

Here `--local` refers to the machine running the connector, regardless of the active compute context. A separate explicit instance target selects a cell workload. Keep this distinction visible in help and status output.

Start with HTTP and WebSocket forwarding. Endpoints require authenticated access by default, with an explicit public option for intentionally public applications. The relay operator supplies a reachable server, DNS, and TLS certificates. A shared hosted relay service, automatic domain provisioning, arbitrary TCP publication, and UDP forwarding are outside this milestone.

Allow the relay to run independently of compute workers and a cluster controller. In that mode, reuse the local state and authorization modules for connector identities and route registrations. The relay retains its own durable route registry, and the public proxy serves only authorized registrations. KVM, TAP setup, and guest images are unnecessary for the relay and connector roles.

Authenticate connectors independently of visitors. Bind each route to an owner, connector session, and destination. Revocation or a detected connector disconnect closes active streams and makes the endpoint unavailable. Reconnection requires renewed authentication and cannot silently claim another connector's route. Bound idle time, concurrent streams, buffers, and bandwidth. Do not automatically replay HTTP requests after a stream fails; a lost response does not prove that the application did no work.

Public HTTP TLS terminates at the relay, which is therefore trusted with request contents. Encrypt the connector link as well. Protect the administrative API separately from public ingress, and never publish the daemon socket or host SSH service as an implicit tunnel target. Arbitrary local destinations require an authorized host operator, not a request from guest code. This preserves guest egress restrictions.

OpenSSH reverse forwarding is useful prior art and can support manual experiments. The product still needs route ownership, endpoint authentication, certificates, and reconnect behavior beyond a raw forwarded port. Reuse maintained SSH, TLS, and streaming libraries rather than designing a new VPN or cryptographic protocol.

### Future shared workspaces for isolated cooperating workloads

Use an ordinary instance for each parent and child. Give each child a separate workspace for deliberately shared files, while keeping its root filesystem, credentials, and private state separate. The parent receives read-only access to authorized child workspaces. Other authorized instances can read them too. This supports agents, build workers, and parallel analysis jobs through the same storage primitives.

The requested contract is:

| Requirement | Proposed behavior |
|---|---|
| Variable number of children | Create workspaces as work appears; no requirement to enumerate them at parent boot |
| Bounded compute concurrency | Run at most X children within a workload group; completed or queued children can retain storage without occupying VM memory |
| Many mounts | Support at least 32 simultaneous workspace mounts in one parent, independently of running-child count |
| Live changes | Attach and detach workspaces while the parent runs; choose safe mount targets at attachment time |
| One writer, many readers | Enforce one authorized writer attempt per workspace at the storage service; allow multiple concurrent readers |
| Semi-persistent data | Retain workspaces across child exit, stop, removal, and parent restart; delete explicitly or under an explicitly configured retention policy |
| Separate isolation | Sharing one workspace does not grant access to another guest's root disk or management endpoint |

An illustrative future workflow is:

```sh
cell volume create child-17 --kind workspace --size 2GiB
cell run --name child-17 -d \
	--mount volume=child-17,target=/workspace,mode=rw AGENT_IMAGE

# The parent is already running; this mount was not declared at its boot.
cell volume attach child-17 --instance parent \
	--target /workspaces/child-17 --mode ro
cell volume detach child-17 --instance parent
```

This syntax is provisional. Attachment IDs and operations must make retries and partial failures observable. Parent/child relationships are workload metadata, not inherited authorization. Guest code cannot create children or grant mounts merely because it calls itself a parent. Any future in-guest orchestration credential must be scoped to its workload group, storage grants, and resource budget.

#### Filesystem sharing rather than one disk per child

Firecracker v1.17.0 supports PCI device hotplug and unplug as a developer preview. It requires `--enable-pci`, a compatible guest kernel, explicit guest PCI rescans after insertion, and guest device release before removal. MMIO does not support this mechanism. Some API descriptions still say drive creation is pre-boot only; the tagged hotplug guide and runtime dispatch describe the PCI path. [Tagged hotplug guide](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/device-hotplug.md), [runtime dispatch](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/vmm/src/rpc_interface.rs)

The tagged PCI bus implementation has 32 slots with slot zero occupied by the root bridge, leaving 31 device slots shared by disks and other devices. A design requiring 32 child block devices plus the parent's existing devices cannot fit that implementation. This is a source-derived limit, not a benchmark performed here. [Firecracker PCI bus implementation](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/vmm/src/pci/bus.rs)

More fundamentally, hotplug does not provide filesystem coherence or safe simultaneous ext4 access. Do not reuse the same writable disk file across guests, swap a mounted disk's backing file to expose another child, or reserve dummy disks at boot to simulate arbitrary mounts.

Recommend a shared-filesystem service owning the authoritative files, with logical workspace mounts over a bounded number of transport connections. One transport can serve many workspaces without allocating a virtio device per workspace. Mounting another filesystem view is a guest operation; it need not hotplug hardware. Run the service in a dedicated storage VM or a suitably confined service. Client guests issue authorized file operations and never mutate its raw filesystem metadata. The host must still avoid mounting block filesystems modified by application guests.

Compare these implementations before selecting one:

| Approach | Fit | Main issue to prove |
|---|---|---|
| Maintained NFSv4.1 service and guest client | Existing filesystem operations and dynamic mounts; useful baseline for local and remote workers | Per-attempt authorization, server-side writer fencing, caching behavior, and isolated transport |
| Guest FUSE client over vsock to a file service | Fits guests without an IP network device and permits workspace-scoped requests | Requires a maintained protocol/backend or substantial work on caching, locking, durability, cancellation, and performance |
| Immutable output revisions with copy/download | Useful for completed results and reproducible handoff | Does not meet live mount requirements; an additional workflow, not an equivalent substitute |

FUSE supplies a kernel/userspace filesystem interface, not a remote storage protocol or consistency guarantee. Avoid committing to a custom filesystem based on the apparent simplicity of mounting it. [Linux FUSE documentation](https://docs.kernel.org/filesystems/fuse/fuse.html)

For the NFS baseline, qualify a fixed-endpoint TCP-over-vsock gateway or an explicitly isolated storage network. Ordinary NFS `AUTH_SYS` trusts client-supplied identities and is insufficient for hostile guest root. Use authenticated per-guest identities with server-enforced workspace grants, or an equivalently isolated gateway that preserves those identities and enforces access. A transport tunnel alone is insufficient. [NFS authentication documentation](https://man7.org/linux/man-pages/man5/nfs.5.html)

#### Visibility, ownership, and failure

Keep access mode separate from consistency and durability. A read-only reader can still observe incomplete application updates. Define a reopen-based visibility contract and measure its bounds; do not promise immediate cross-VM visibility for arbitrary in-place writes. NFS has cache-coherence limitations, including stale-data possibilities; mount options alone do not create transactional shared memory. [NFS coherence documentation](https://man7.org/linux/man-pages/man5/nfs.5.html)

For reliable handoff, recommend writing a new output file, flushing it, and atomically renaming it into place. Verify file and directory durability operations for the selected backend. Readers reopen after publication. Consistent multi-file results need an immutable revision plus an atomically published manifest; independent renames are not a multi-file transaction. Publication is an application convention until a separate publication API is implemented. Unpublished live files may remain partial after a crash.

Qualify permissions, ownership mapping, rename, locks, open handles, `mmap`, and file-change notifications. Do not promise local-filesystem equivalence for every application. In particular, SQLite WAL requires cooperating processes on the same host and does not work across a network filesystem. Share exported results rather than a child's live WAL database. [SQLite WAL limitations](https://www.sqlite.org/wal.html)

Enforce permissions at the storage service, even if a reader has root inside its VM. Bind grants to workspace, instance, run attempt, access mode, and expiry. A new writer must not be admitted until the old writer's access has been fenced at the service or its termination verified. Controller leases or guest-reported unmounts alone cannot exclude a partitioned writer. If the selected backend cannot prove safe fencing, block writer reassignment until termination is established. Do not advertise automatic failover.

Reconcile durable attachment intent separately from the live mount and access grant. Install mounts into the application namespace, using a reserved subtree such as `/workspaces` for dynamic targets initially. Reject path traversal, symlink escapes, duplicate targets, and mounts that hide runtime files. Requests can choose new paths after boot; boot-time target enumeration is unnecessary. Reestablish desired mounts on restart before launching dependent work. Failed mounts must not leave an ordinary writable directory that the application mistakes for the workspace.

Normal detach flushes and unmounts before releasing the grant; busy mounts report a visible busy state. Explicit revocation denies further server I/O independently of guest cooperation and leaves mount cleanup observable. It cannot erase data already read or cached. A storage outage must surface as stalled or failed I/O under a documented recovery policy, never an apparently empty replacement volume. Test cancellation and shutdown under blocked I/O before choosing timeout settings that could lose writes.

Deleting a parent or child does not cascade into workspace deletion. References, active grants, and pending cleanup protect data from collection. Optional expiry must define when its clock starts and how blocked deletion is reported. Quotas cover retained bytes, inodes, mounts, open files, bandwidth, and storage-service overhead separately from concurrent VM limits. Sharing reads with N instances does not reserve N copies of the dataset, but caches and connections still consume resources.

Start qualification on one host, then test a parent and children on different workers. A storage-node failure can make every dependent workspace unavailable even while compute survives. Durability initially means the storage node's disk survives; replication, backups, and application-consistent snapshots require separate work. Restoring a VM snapshot must acquire current grants and reconcile attachments, never revive a superseded writer credential.

### Failure semantics

| Failure | Contract |
|---|---|
| CLI disconnects | Execution continues unless explicitly canceled |
| Worker daemon restarts | Discover and reattach to surviving VMs |
| Controller fails | Existing workloads continue; placement and configuration changes pause |
| Host reboots | Previous process memory is lost; restart only according to recorded policy |
| Worker becomes unreachable | Mark execution unknown; do not claim it stopped |
| Stateless service loses a worker | Allow replacement, accepting possible temporary duplicate execution |
| Job outcome becomes unknown | Require its retry policy or operator action |
| Volume-owning worker disappears | Do not attach a replacement copy elsewhere automatically |
| Old worker reconnects | Reconcile attempts and stop superseded execution |
| Disk fills | Stop admission and reclaim only safe cache data |
| Deletion targets an offline worker | Retain pending deletion until termination is confirmed |
| Remote context connection fails | Report the remote target and operation identity; never fall back to local execution |
| Tunnel connector disconnects | Endpoint becomes unavailable; application execution continues independently |
| Relay restarts | Load registered routes, but require authenticated connector reattachment before serving them |
| Future workspace service becomes unavailable | Report affected mounts and blocked I/O; do not substitute empty storage or silently change backing data |
| Future workspace writer becomes unreachable | Preserve readers where storage remains available; fence the old writer before granting a replacement |

Default direct instances to no automatic restart. Add explicit `on-failure` and `unless-stopped` policies with bounded backoff. Persist manual stop intent so it survives daemon and host restarts. A host-reboot outcome is uncertain, not a confirmed application failure; `on-failure` does not silently retry it. `unless-stopped` explicitly permits recovery by a new attempt.

A generation number prevents stale messages from changing current records. It cannot stop a partitioned VM from writing to an external database. Exactly-once side effects and transparent stateful failover are not initial guarantees. Fencing for shared writable state must be enforced at the storage destination or through verified termination of the old host.

Drain stops new placement and replaces stateless services through normal reconciliation. It allows jobs to complete within a declared deadline and reports interactive instances and local volumes as blockers. It does not silently discard them.

### Later capabilities

After the local and cluster contracts work:

- Workload autoscaling through the controller API.
- Prepared-image snapshot acceleration.
- Explicit session checkpoint and restore.
- Additional runtime backends.
- Additional architectures.
- Replicated storage and fencing.
- Dynamic shared workspaces with one writer and multiple readers, qualified separately from replication.
- Controller HA.
- Reverse tunnels as described above; control-plane connectivity through NAT remains separate later work.

Snapshots require separate treatment of memory, machine state, disks, identity, and connection recovery. They are not necessary for a correct first runtime. Prepared snapshots must precede secret injection. Session checkpoints contain user data and need their own durability and ownership contract. [Firecracker snapshot documentation](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/snapshot-support.md)

GPU support needs separate validation. The upstream VFIO tracking issue was still open during research. [Firecracker VFIO issue](https://github.com/firecracker-microvm/firecracker/issues/5679)

Agent environments can initially use ordinary instances with exec, files, restricted egress, and optional lifetime limits. Introduce specialized session APIs only when these operations prove insufficient.

## 5. Research conclusions, delivery, and validation

### Existing code and evidence

At planning time, the cell workspace contained two Rust library crates with example code and no implemented CLI or orchestration system. The Nix environment listed Firecracker, network tools, and filesystem utilities. Implementation status is tracked in [README.md](README.md) and the [verification reports](verification/phase-2.md). The first alpha checklist is tracked in [todo.md](todo.md).

The initial environment work packaged the official static Firecracker and matching jailer v1.17.0. A subsequent environment check booted a Linux 6.1.188 guest through KVM, configured it through the Firecracker API, verified a write to its virtio disk, and observed a clean shutdown. Flake evaluation and formatting checks passed. Full jailer execution was not tested because the session blocked privilege elevation. That initial check validated basic Firecracker operation. Subsequent lifecycle and image results are recorded separately in the implementation evidence. Networking and privileged containment qualification remain separate gates.

The local references provide concrete lessons:

- Kubernetes separates reconciliation from scheduling and reserves capacity before binding. Use those principles without adopting its extension system.
- The [celld guarantees](thirdparty/celld/docs/guarantees.md) depend on controlled storage acknowledgements and output. Arbitrary guest processes do not provide that control.
- The [sabares VM manager](thirdparty/sabares/crates/manager/src/vm_manager.rs) provides a Firecracker integration reference, but keeps lifecycle state in memory, uses a fixed startup delay, and returns a VM ID after a failed start. It reuses the API socket path for vsock and attaches the supplied root disk as writable without creating a private clone. Replace those lifecycle and storage assumptions.
- The [SPACE architecture](thirdparty/SPACE/docs/architecture.md) provides more extensive sandbox, image, and recovery prior art. Its product model should not determine cell's first interface.

### Reuse and differentiation

| Project | Relevant evidence | Implication for cell |
|---|---|---|
| SPACE | Rust, Firecracker, durable desired state, and direct worker management as well as Kubernetes integration | Language and independence from Kubernetes are not sufficient differentiation |
| E2B Runtime | API, node orchestrator, guest agent, template builder, and proxy; Embed packages a single-machine deployment | Strong guest interaction and prepared environments are established expectations |
| Deno celld | Compact deployment model for Workers and Durable Objects | Study operational simplicity without inheriting unrelated persistence guarantees |
| Microsandbox | Local microVM workflow, described as beta during research | Compare local installation and developer experience |
| Nomad Firecracker driver | README identifies Firecracker 0.25.2 as the last working version | Treat as prior art rather than a verified current backend |

Sources: [SPACE architecture](https://space.docs.perplexity.ai/guide/architecture.html), [E2B Runtime](https://github.com/e2b-dev/runtime), [celld](https://github.com/denoland/celld), [Microsandbox](https://github.com/superradcompany/microsandbox), and [Nomad driver requirements](https://github.com/cneira/firecracker-task-driver#requirements).

Cell's distinguishing hypothesis is a coherent progression from an ordinary local application to an orchestrated workload, with the same CLI and packaging input. Validate that experience with users rather than assuming Rust or microVM isolation is sufficient differentiation.

Compare the same HTTP application, finite job, and interactive environment across relevant alternatives. Record installation prerequisites, image preparation, lifecycle behavior, diagnosis, and recovery. Separate unsupported features from features that require configuration. This research informs scope; it does not require reproducing every competing feature.

### Main risks and responses

| Risk | Response |
|---|---|
| "Universal" expands into Docker, Kubernetes, and a VM manager at once | Make the local application release a separate acceptance gate |
| OCI support appears broad but fails on common images | Publish the compatibility contract and test contrasting image families |
| First-run preparation overwhelms the simple CLI experience | Automatic preparation, visible stages, caching, and explicit prefetch |
| Privileged image or filesystem handling exposes the host | Isolated builders, guest-only filesystem mounts, narrow helper operations |
| Retained data is mistaken for replicated data | Distinct instance and volume lifetimes; explicit node affinity and failure reporting |
| Restart and retry policies duplicate side effects | Attempt identity, uncertain outcomes, explicit policies, no exactly-once claim |
| Guest interaction becomes a throughput bottleneck | Measure vsock forwarding and stream fairness before expanding protocol features |
| Supporting host variations consumes the project | Start with one tested architecture and host profile; reject unsupported prerequisites |
| Snapshot optimization delays correctness | Complete cold boot and recovery before snapshot work |
| Remote execution affects the wrong machine | Explicit contexts, visible targets, and no fallback to local execution |
| A VPS cannot run nested microVMs | Qualify KVM independently; allow client, controller, and relay roles without it |
| Tunneling exposes host administration or bypasses guest policy | Separate route and management authority; bind destinations explicitly |
| A packaged node depends on itself or assumes broad host privileges | Native installation first; qualify containerized and nested-node deployment separately |
| Live sharing is mistaken for attaching one ext4 disk to several VMs | Keep local block volumes exclusive; use a separate shared-filesystem backend |
| A partition leaves two workspace writers | Enforce fencing at the storage service or block reassignment until verified termination |
| Shared workspaces expand into a custom distributed filesystem | Compare maintained backends in a separate feasibility gate; keep the first release on local block volumes |
| Retained child state exhausts storage despite a low VM concurrency limit | Separate storage quotas and retention from running-child limits |

### Milestone 1: one complete application

Implement only enough to run a prepared test application in a jailed microVM, observe actual readiness, execute a command, collect logs, and stop it.

Acceptance:

- Startup failures are distinguishable from application exit.
- Worker restart preserves the running VM.
- Cleanup removes owned resources.
- Limits remain effective when guest code misbehaves.
- A host qualification command explains missing prerequisites without changing host configuration.

### Milestone 2: Docker-like local release

Add automatic OCI preparation, image caching, lifecycle commands, TCP publication, public and disabled egress, file copy, and named volumes.

Demonstrate:

- An HTTP server.
- A command-line batch application.
- An interactive shell.
- A database using a named volume.

Test glibc-based, Alpine-based, distroless, and non-root images. Include entrypoint and command overrides, working directories, ownership, whiteouts, symlinks, hardlinks, and stop signals.

Verify that stop/start retains instance files, instance removal preserves named volumes, and `--rm` removes only instance-owned data. Verify that competing starts cannot attach a local block volume twice, including a read-only second attachment. Unsupported live attachment and shared-access requests fail before side effects.

This is the first release boundary. Do not postpone its usability work until clustering.

### Milestone 3: local orchestration

Add declarative services and jobs, explicit restart policies, health checks, updates, and rollback.

The implementation supports `cell deploy FILE.toml` for one service with
immutable revision records, idempotent reapply, inspection, and recoverable
removal. Ordinary instances and declared services share explicit `never`,
`on-failure`, and `unless-stopped` policies with durable manual suspension,
boot-relative backoff, and termination-confirmed starts. See
[the workload contract](docs/workloads.md) and [automatic restart](docs/restart.md).
Historical attempt files, outcomes, and internal restart operations have
[bounded retention](docs/retention.md), with admission waiting for safe collection.
HTTP and regular-file [readiness checks](docs/readiness.md) now gate new published
connections, retain existing streams, and continue during controller outages.
New declarations have independent [service-owned listeners](docs/service-publications.md)
with attempt-scoped routing and connection counts. [Revision updates and rollback](docs/updates.md)
now keep serving and candidate launches separate, preserve healthy stateless
capacity through failed readiness, and drain acknowledged old connections before
retirement. Exclusive local volumes require stop-before-start and confirmed
termination. Rollback uses a prior pinned image and a fresh instance; it preserves
volume data. See [update verification](verification/updates.md).
[Finite jobs](docs/jobs.md) retain separately identified run results, preserve their
pinned image and writable disk across bounded known-failure retries, and require
explicit acknowledgement before rerunning an unknown outcome. Equivalent
reapply never resets a completed run. Local scaling now has a CLI and count
reconciliation. Bounded local scaling has completed its
[acceptance checks](verification/scaling-qualification.md). Complete local
orchestration has also passed its diagnostic
[acceptance checks](verification/local-orchestration.md), including controller
loss during restart, update, explicit rollback, removal, and attempt collection.

Workloads now persist a desired revision and count separately from uniform
replica records. Serving launch identity and rollout state belong to each
replica. [Migration verification](verification/replica-ownership.md) covers
legacy execution and receipt preservation. Service declarations now accept
0..16 replicas. Revision acquisition has its own durable identity and pinned
resolved template, independent of VM creation. Publisher route sets now have
capability checks and generation acknowledgement. Scaling acceptance now covers
count changes throughout rollouts, failed readiness, rollback at the current
count, exclusive-volume fencing, bounded admission, and SSH control. All 16
supported replicas ran with balanced traffic. Capability admission reads bounded
metadata while supervisors verify artifact contents before boot, preserving
controller responsiveness during scale-up. See
[scaling acceptance](verification/scaling-qualification.md). The complete local
orchestration qualification does not close the remaining image-release or
separate-machine installation tasks.

Demonstrate a failed service update preserving the healthy version and a stateful update respecting exclusive volume ownership. Manual stops remain effective across restarts. Unknown job outcomes remain visible until resolved through the declared policy.

### Milestone 3a: remote standalone operation

After the local release, add SSH-backed contexts, explicit local forwarding, and the host SSH convenience command. This milestone can ship without cluster scheduling. Remote installation uses the native host package; packaged nodes remain a separately qualified deployment option.

The [native host archive](docs/packaging.md) now contains the static CLI, matching
Firecracker and jailer, formatter, verified guest artifacts, and CA certificates.
[Diagnostic package acceptance](verification/packaging.md) runs OCI preparation,
HTTP serving, guest management, controller recovery, retained start, and public
HTTPS acquisition with the Nix store and checkout hidden. Installation,
service configuration, and upgrade ownership now have
[diagnostic user-service acceptance](verification/installation.md) with the real
systemd manager. Content-based release paths keep running VM dependencies
available across controller upgrades. System-manager installation remains unqualified. The separate-kernel workflow
has the VM evidence below. Jailed-system work remains deferred.

Native installation now checks both database formats before changing the
selected release or restarting the service. Releases declare formats reported
by their executable through `cell version --json`. See
[native release refresh](verification/native-release-refresh.md) for its
initial checks. The subsequent [platform-selection release](verification/platform-selection.md)
passes all six forward-upgrade interruption points against the retained
schema-22 archive and separately verifies incompatible downgrade refusal.
The deleted historical archive was not reconstructed.

The [installed-node SSH driver](verification/remote-installation.md) now covers
archive transfer and activation followed by deployment, binary copy, explicit
forwarding, connection loss, controller adoption, update, rollback, and cleanup.
Its current isolated-client fixture passed nine workflow checks and six
ownership checks. It shares one host kernel and explicitly does not satisfy
the separate-machine gate. Production mode requires different machine and boot
identities before creating server files.

The [VM node qualification](verification/remote-node-vm.md) now passes the nine
installed-node checks using an isolated QEMU Linux server with nested KVM and a
client without usable KVM. Distinct boot and machine identities, independent
filesystems, and independent loopback addresses satisfy the separate-machine
workflow gate. Both kernels run on one physical host; cross-host disaster
recovery and independently powered hardware remain separate qualification.

Acceptance:

- Run, inspect, stop, exec, logs, and file transfer work against one owned server from another machine.
- The CLI can connect without local KVM or a local daemon.
- Changed SSH host keys fail verification, and wrong socket permissions produce an actionable error.
- Remote `-p` binds on the server; explicit forwarding binds on laptop loopback.
- Client imports transfer bytes rather than referring to nonexistent server paths.
- Network loss does not stop workloads, create duplicate attempts, or change the selected target.
- A host shell and an instance shell have distinct targets and credentials.

### Milestone 4: a small cluster

Add enrollment, remote workers, placement, resource reservations, proxy routing, drain, and manual scaling.

The first implementation increment adds a persistent worker identity and
`cell node inspect` for the selected standalone endpoint. The identity belongs
to the worker journal, independently of controller snapshots and kernel boots.
Observed host capacity does not grant a reservation. Distributed execution
follows in [the open qualification checklist](#open-qualification-checklist).

[Authenticated worker enrollment](verification/enrollment.md) now establishes a
cluster authority without replacing existing standalone resource identities.
It uses pinned CA trust, single-use role-scoped credentials, worker-generated
keys, mTLS identity checks, explicit renewal, and durable revocation. Worker
schema 12 retains cluster ownership independently of credential files.
[Worker sessions](verification/worker-sessions.md) add an authenticated agent,
automatic certificate renewal, ordered capacity reports, and CLI availability.
Worker schema 13 preserves agent generations and the accepted controller epoch.
Cluster registry schema 2 preserves controller generations and session receipts.
Explicit credential recovery now retains the worker's new key locally and
exchanges a public request and certificate through the protected administrator
API. It preserves the existing node, execution journal, and session generation
fence while retiring old credentials. Controller schema 31 fences readers that
cannot preserve registry-3 recovery receipts. See
[credential recovery verification](verification/credential-recovery.md).
Worker-owned volumes now have independent durable intent and observation over
the authenticated control channel. They use the existing formatter and exclusive
disk leases on the owning worker. Placement pins mounted workloads to that node;
disconnection never authorizes replacement storage. See
[remote volume verification](verification/remote-volumes.md). Explicit node
draining now retains scheduling policy and replay receipts, moves eligible
services through ordinary rollout, and reports retained instances, jobs, and
volumes as blockers. See [drain verification](verification/node-drain.md).
Automatic replacement after qualified worker loss now restores eligible
stateless capacity while retaining old cleanup ownership, local-volume
unavailability, and unknown job outcomes. Controller restart resets an
unfinished suspicion period. See
[failure verification](verification/worker-failure.md).
Direct service ingress is described below. Proxy join, probe, and renewal now
retain a separate durable role in node journal 22 and use registry-4 role-scoped
identity endpoints. See [proxy enrollment verification](verification/proxy-enrollment.md).
Separately enrolled proxies now serve declared cluster services over direct
worker ingress. Registry 5 retains route ownership, acknowledgements, and
connection counts so proxy loss cannot bypass rollout draining. See
[proxy routing verification](verification/proxy-routing.md). Expired proxy
credentials now recover through the protected operator API without changing node
role, actor history, or route ownership. See [proxy recovery verification](verification/proxy-recovery.md).
External fencing now releases unavailable proxy ownership after the operator
stops the original process or host. Registry 6 atomically records its inspected
ownership digest, revocation, listener release, and evidence receipt. It preserves
exact retries after controller loss and refuses stale inspections. Earlier
registry-5 controllers refuse the new history. See
[external fencing qualification](verification/proxy-fencing.md).
Current clients now delegate enrolled-worker exec, live logs, terminal, and file
copy to a separately enrolled attachment relay. Application payloads use
client-to-worker TLS through that relay. One-use tickets retain the exact
attempt and action; the controller remains responsible for authorization and
management lifecycle. Registry 7 fences relay actors and acknowledged worker
addresses. Configured relay failure does not fall back to controller payload
forwarding for current clients. Older clients retain their upgrade path. See
[proxy attachment qualification](verification/proxy-streams.md).

Controller startup now validates and replays accepted history before schema
migration. Future schema changes publish an atomic accepted checkpoint before
replacing the local projection. This preserves authority and receipts when
distributed placement adds controller metadata. See
[controller migration verification](verification/controller-migration.md).

The worker runtime now consumes a durable accepted-intent projection in its own
journal. Real microVM tests preserve execution and data through controller loss
and agent restart without a worker controller database. Ordered commands and a
durable observation outbox retain attempt identities and termination proof.
Authenticated delivery now supports `run -d --node`, stop, start, removal, and
prepared-artifact transfer. Downloads run separately so acquisition failure does
not block control. Controller schema 26 retains delivery history; worker schema
15 protects assigned-node ownership. See
[worker intent verification](verification/worker-intent.md) and
[remote dispatch verification](verification/remote-dispatch.md).

Service revisions now accept opt-in `[placement] mode = "cluster"` and label
requirements. Placement and resource reservation share the instance creation
transaction. Ordered worker reports supply capabilities and capacity. Replica
spreading, manual scaling, and rolling revision replacement use the existing
workload lifecycle. Reservations remain through disconnection and stop until
confirmed removal. Controller schema 27 preserves placement in immutable
revisions; worker schema 16 requires CPU admission and remote service completion
logs. See [service placement](docs/placement.md). The current package also passes
[six cluster checks across independent kernels](verification/cluster-pilot.md#cluster-workflow-across-separate-kernels)
on the host and an isolated VM. Physical cross-host qualification remains open.

Finite jobs also support cluster placement. A capable worker receives the same
durable intent, and retries keep its private disk and node assignment. The job
controller waits for termination proof and completion receipt before retrying.
Timeouts cannot become finished results while disconnected execution remains
live. Controller schema 28 retains bounded logs by instance and attempt; worker
schema 17 transfers completion for all remote allocations. Unknown outcomes
still require explicit acknowledgement. Copy and ingress routing remain open. See
[finite jobs](docs/jobs.md).

Remote history collection now grants explicit old attempt IDs, waits for worker
resource-removal proof, and then drops controller history. Current execution and
its disk predecessor remain pinned. The worker retires heavy records only after
accepting the controller's smaller graph and keeps compact ID tombstones to
prevent reuse. Controller schema 29 and worker schema 18 preserve this protocol.
See [remote history verification](verification/remote-history.md).

Live log reads and exec now use separate outbound worker channels over mTLS.
The controller grants short-lived tickets bound to node, instance, attempt, and
worker session. The worker checks accepted ownership before guest access.
Interactive input, PTY changes, output, and exit results use the existing guest
stream protocol. The CLI pins creation, status, and reattachment to the selected
attempt; explicit `--attempt` preserves that choice on retry. Slow readers and
channel limits do not block lifecycle control. Revocation and replacement close
channels while VM execution remains independent. This original controller
transport remains available for older clients and clusters without a configured
relay. Current clients use the separate proxy data path after relay enrollment.
See [original attachment verification](verification/remote-attachments.md) and
[proxy attachment qualification](verification/proxy-streams.md).

The portable proxy release now passes 69 checks covering attachment relays,
service routing, credential recovery, external fencing, all six installer
interruption boundaries, and fresh execution with the checkout and Nix store
hidden. It reuses the saved guest images and qualifies the packaged static
executable. Physical multi-host deployment and the pilot fault matrix remain
open. See [portable proxy evidence](verification/proxy-streams.md#portable-package).

Running worker instances also support upload and download through those
channels. The controller binds uploads to their immutable instance and contents;
the guest retains durable receipts on the private disk. Replaying an old receipt
does not overwrite a later file or follow a reused name. Copy pins the current
application attempt, while confirmed receipts remain recoverable after retained
restart. Unsupported agents receive no copy tickets. Policy cancellation also
wakes a relay whose peer leaves its write half open, reclaiming its channel slot.
See
[remote copy verification](verification/remote-copy.md).

Stopped remote copy retains independent management grants in controller schema 30
and worker schema 20. Grants block application restart and removal until the
worker reports termination, reserve additional helper memory and scratch, and
retain retired helper identities. This is the control-log foundation for stopped
worker copy. The worker actor now drives management boot and staged transfer,
retains launch ownership across restart, and waits for termination acknowledgement.
Controller attachment creation and grant-scoped artifact transfer now connect
the public CLI to the worker helper. Agents advertise `management_version = 1`.
Confirmed upload receipts survive controller reconstruction and can replay
without another helper. See
[stopped remote copy verification](verification/remote-stopped-copy.md).

Published cluster services now use the existing independent service publisher
and a private worker ingress listener. Application traffic travels directly
between those processes over mTLS. Port certificates bind node, service revision,
instance, attempt, and guest port. Cached routes continue admitting connections
until certificate expiry during controller process loss. Admitted streams keep
their backend across refresh, subject to idle and session limits. Controller
schema 32 fences this declaration support; worker and guest formats remain
unchanged. See [the ingress workflow](docs/ingress.md) and
[portable ingress qualification](verification/remote-ingress.md).

Run the same workload definition on one machine and two workers. Demonstrate migration of stateless service capacity and visible unavailability for a lost local volume. Verify that delayed observations cannot overwrite newer attempts and lost responses cannot cause a second launch of the same attempt.

The current portable archive also passes [eight cross-kernel reply-loss checks](verification/cluster-lost-replies.md). A private transport consumes committed deployment and scaling replies before closing the client connection. Replaying the same request preserves accepted generations, revisions, replica counts, and launch markers. The [combined worker-control exercise](verification/worker-control-loss.md) also passes exact command and terminal-observation replay after lost committed replies. The [old-poll replay exercise](verification/stale-worker-observation.md) additionally fences a genuine old terminal poll after the same instance restarts into a new attempt, preserving its new VM and private data. [Observation-only replay](verification/stale-observation-only.md) now passes with a current receipt. Broader reordering and independently powered host failures remain pilot requirements.

### Milestone 5: pilot hardening

#### Open qualification checklist

These unfinished tasks were moved from `todo.md`. Keep each item open until its qualification requirements are met. Physical-host, storage-stress, and durability-fault qualification remain deferred at the user's request. Normal persistent-storage acceptance on this host is authorized and tracked in `todo.md`.

- [ ] Qualify additional invoking-machine operating systems and broader packaged worker deployments. Configured worker services pass [84 archive, upgrade, reconfiguration, and reboot checks](verification/worker-configuration.md). Physical-host and additional invoking-OS qualification remain open.
- [ ] Have another operator install and diagnose Cell using the documentation. Record the exact archive, host prerequisites, commands, diagnosis, and cleanup. This human acceptance requirement remains unverified; see [release status](docs/release-status.md).
- [ ] Complete broader cross-host recovery, including an unreachable source with uncertain worker ownership, arbitrary installed release paths and cluster endpoints, and restored external encryption keys and credentials. The standalone tree relocation exercise requires a quiescent, fenced source and does not establish these broader guarantees.
- [ ] Qualify unchanged workload definitions across two physical hosts, including scaling, controller outage, worker reconnection, lost replies, and delayed observations. Deferred at the user's request. The independent-kernel fixtures already cover [lost client replies](verification/cluster-lost-replies.md), [worker reply loss](verification/worker-control-loss.md), and [stale worker polls](verification/stale-worker-observation.md), but both kernels share physical hardware.
- [ ] Qualify the remaining storage-stress and durability-fault cases. These broader cases remain deferred; normal persistent-storage acceptance is tracked separately in [todo.md](todo.md). Preserve existing artifacts and keep host filesystem remediation deferred.
- [ ] Qualify the cluster fault and credential cases in the plan's pilot-hardening milestone before claiming cluster readiness.

#### Pilot fault coverage

Run real-host fault tests covering:

- Crashes during image preparation, reservation, VM boot, and cleanup.
- Lost creation responses and repeated requests.
- Controller outage and worker reconnection.
- Worker restart and host reboot.
- Full disks, memory pressure, output floods, and slow clients.
- Malformed OCI archives, expansion limits, and digest mismatches.
- Host, metadata, private-network, spoofing, and IPv6 access attempts.
- Volume attachment races and interrupted shutdown.
- Stale observations, uncertain job outcomes, and pending deletion.
- Expired credentials, wrong-role identities, and undeclared port access.
- Upgrade, backup, and restore.

Use unit tests for state transitions, integration tests for storage and protocols, and real KVM tests for isolation and recovery. Mock runtimes cannot establish host containment.

The current portable release now passes a live authorization exercise with two
enrolled agents and a surviving VM. It checks credential and role rejection,
cross-worker session and artifact fencing, request limits, slow-client expiry,
and revocation through controller restart. See the [pilot evidence and remaining
matrix](verification/cluster-pilot.md). The authorization checks use one kernel
in diagnostic unjailed mode. The current package also passes nine cross-kernel
checks including a worker VM hard reset: interrupted execution remains unknown,
and an explicit restart retains flushed private-disk data. See
[worker-host reset qualification](verification/cluster-pilot.md#worker-host-hard-reset).
Physical-host reboot, unflushed storage failures, and the complete pilot gate
remain open.

The native installer now supports `--role worker` for pre-enrolled worker
state. The default worker service survives agent crashes and starts
automatically after an isolated worker-kernel reset without changing node
identity or discarding retained files. The archive passes 66 worker,
controller-installation, fresh-package, and compatibility checks. See
[worker service qualification](verification/worker-installation.md).
Persistent placement labels and ingress now use the same installer with
explicit worker `--reconfigure`. Genuine worker upgrades, all six interrupted
profile-change boundaries, rollback after a real bind failure, and persisted
configuration after worker-kernel reset pass in the
[84-check configuration release](verification/worker-configuration.md).
Existing application execution and retained data survive agent changes.

A further [thirteen-check cross-kernel run](verification/stale-observation-only.md)
isolates stale observation handling from old-command receipt rejection. A genuine
old observation paired with a current receipt is acknowledged while the newer
attempt and actual running VM remain unchanged. The same run covers lost client
and worker replies, controller loss, reconnection, and cleanup. Physical-host
qualification remains deferred; this does not complete the pilot fault matrix.

The [seventeen-check worker storage exercise](verification/worker-disk-pressure.md)
now reaches real ENOSPC on a dedicated bounded filesystem while another worker
continues accepting work. Releasing space permits stop reconciliation and explicit
restart with guest-flushed private data intact. A separate unflushed marker
check failed and remains recorded as a qualification limit. The fixture uses
RAM-backed storage; physical-device failure, controller disk exhaustion, and
combined memory pressure remain outside that result.

The supervisor now skips unchanged application-log and snapshot writes.
[Its native archive](verification/quiet-supervisor.md) passes 45 diagnostic
checks, 406 Rust tests, and Clippy. Under real worker state ENOSPC, the original
quiet VMM stays live and publication metadata remains unchanged. Releasing space
completes the accepted stop, and an explicit restart retains guest-flushed data.
Host storage initially blocked qualification; the resumed run passed after an
owned atomic-write probe succeeded. Changed output and state still require
storage, and broader physical-host and pilot qualification remain open.

The same archive passes [20 cross-kernel memory-pressure and fault checks](verification/worker-memory-pressure.md). A bounded stress process holds the
isolated worker below 512 MiB available memory while another worker boots and
executes work. A real kernel OOM then kills the preferred stress process while
the original agent and application VM survive. Simultaneous disk and memory
exhaustion and arbitrary OOM victim selection remain open. Further
storage-stress and durability-fault qualification remain deferred at the user's request.

### Milestone 6: standalone relay and reverse tunnels

After the compute pilot, add relay registration, outbound connectors, authenticated HTTP endpoints, and WebSocket forwarding. Keep relay-only deployment independent of the scheduler.

Acceptance:

- Reach a local web application through an owned VPS when the application machine accepts no inbound connections.
- Reach a declared cell instance port without exposing its management channel.
- Run the relay and connector on machines without KVM.
- Refuse unauthorized endpoint access, route takeover, and undeclared upstream destinations.
- Exercise connector sleep, network changes, relay restart, credential revocation, and slow clients.
- Existing streams fail visibly on disconnect; reconnect admits new streams without replaying prior requests.
- Public endpoints require explicit exposure, and management listeners remain separate.
- Stopping a tunnel removes access without stopping or deleting the application.

### Future milestone: dynamic shared workspaces

This is outside the initial release and independent of the reverse-tunnel milestone. Schedule it after local lifecycle and volume ownership are reliable. The one-host feasibility experiment can precede cluster work; cross-node qualification depends on the cluster contracts. Do not implement it as part of the initial named-volume feature.

First compare NFSv4.1 and a viable FUSE-over-vsock implementation using real microVMs. Record dependencies, guest-kernel changes, permission enforcement, writer fencing, file semantics, and resource cost. Select a backend only after demonstrating dynamic mounts under restricted egress and safe access control. If neither candidate meets the contract, keep the capability deferred and record the failed requirement rather than shipping snapshot copies under a live-sharing name.

Then add workspace creation, attachment operations, service-side grants, retention, and a generic workload-group concurrency budget. Acceptance:

- Boot a parent with no child workspace mounts. Create 40 child workspaces over time with a running-child limit of four. Attach at least 32 concurrently to the parent and change the set repeatedly without restarting it.
- Keep the parent reading while each active child writes to its own workspace. Separately exercise at least 32 concurrent readers of one workspace with one writer; these are different scaling dimensions.
- Verify that root in a read-only guest cannot write, claim another workspace, impersonate its writer, or access private child files. A second writer request must fail atomically.
- Verify writer flush, reader reopen, atomic single-file publication, and consistent multi-file handoff through a manifest. Document measured visibility latency and unsupported filesystem behavior.
- Preserve files after child exit, removal, parent restart, and storage-service restart when the backing disk survives. Verify explicit deletion, configured expiry, quota exhaustion, and protected references.
- Retry attachment requests after lost responses; crash the guest agent and worker during attach/detach; reconcile one intended mount without duplicate grants or leaking targets.
- Exercise busy mounts, open handles, revocation, blocked I/O, and malformed paths. Revocation must deny subsequent server operations even if guest unmount fails; previously cached bytes remain outside that guarantee.
- Partition a writer from the controller while it retains storage access. Prove the storage service rejects its writes after replacement is granted. If that cannot be proven, verify replacement remains blocked until old execution is terminated.
- Repeat across two workers, including storage-node loss and reconnect, without granting general cluster-network access to guests. Do not claim data survives loss of the storage disk without a separately tested backup or replication mechanism.
- Run 1,000 attach/detach cycles and check grants, mounts, descriptors, connections, and storage references for leaks. Measure parent and service memory, metadata throughput, small-file latency, and fairness under one noisy child.

None of these shared-storage checks has been run yet. The existing Firecracker boot test establishes neither hotplug operation nor shared-filesystem behavior.

### Measurements and release requirements

Measure separately:

- First use with an uncached image.
- Launch from a prepared image.
- Concurrent starts.
- Application readiness.
- Proxy throughput and latency.
- Total host memory per instance.
- Disk consumption and reclamation.
- Recovery after daemon restart.

Firecracker's documented boot timing ends at guest userspace startup. It is not the latency of a usable application. Record hardware, host and guest kernels, image size, resource limits, and concurrency with every result. [Firecracker specification](https://github.com/firecracker-microvm/firecracker/blob/main/SPECIFICATION.md)

The [indexed native package's endurance run](verification/endurance.md) now
passes 1,000 real create/exec/stop/remove cycles on one diagnostic KVM node.
All 3,006 recorded process identities ended, all 64 cleanup samples pass, and
final collection reclaims unused content. Persistent removal and idempotency
metadata is counted separately. The report includes hardware, guest limits,
process memory, timings, and the retained archive's exact identity.

Require:

- No accumulating owned resources after 1,000 create/remove cycles.
- Explainable progress and failure reasons for every operation.
- Verified instance and volume lifecycle semantics.
- No duplicate launch from retrying the same creation request.
- Successful recovery and backup restoration exercises.
- Installation and diagnosis by another operator using the documentation.

The [current implementation audit](verification/current-plan-audit.md) maps
the implemented milestones and remaining gates to their actual evidence.
A fresh offline source build now passes 446 workspace tests and Clippy with
warnings denied. Independent operator acceptance is still missing, and the
physical-host, storage-fault, durability, and complete pilot requirements remain
open. Normal persistent-storage and current archive acceptance are tracked in
[todo.md](todo.md).

Expose structured instance and attempt events, startup-stage timings, scheduling reasons, disk headroom, resource reservations, proxy errors, and cleanup failures. Keep per-instance identifiers in logs rather than unbounded metric labels.

Back up controller state, required immutable artifacts, and encryption keys. Document local volume backups separately. Initially require stopped workloads for a consistent volume backup. Database backup alone does not protect application data.

The implemented [cold whole-node restore](docs/backup.md) preserves private and
named-volume data, inventories a later surviving VM before restoration, and
uses a durable `recovery.json` startup fence. [Restore verification](verification/cold-restore.md)
includes SIGKILL of a restoring process with a partially replaced database.
Controller schema 24 fences earlier readers. This qualification is limited to
complete snapshots, stopped execution, and the original state path; automatic
controller-only reconciliation and cross-host restoration have separate evidence below.

The [offline recovery inventory](verification/recovery-inventory.md) now compares
worker attempts against the controller's current instances and retained history,
and reads disk, builder, helper, volume, publisher, and process ownership under
the daemon lock. It reports incomplete reconciliation without modifying workers
or clearing the startup fence. Automatic resumption remains separate work.

Automatic controller-only recovery also needs independent operation authority.
The current `WorkerRecord` retains execution identity, observation, and cleanup
proof; `SupervisorConfig` retains the launch specification. Neither preserves
the original client mutation receipts or the complete later desired-state
history. Before implementing adoption, persist and reconcile accepted lifecycle
operations, their stable request identities, and their ordering outside the
controller database. A later stop or removal must dominate an older restored
running intent. Missing authority remains unknown and fenced. Include lost
create, start, stop, and removal receipts in recovery qualification; reconstructing
a live VM's configuration alone cannot establish retry identity or permission
to launch another attempt.

The [authority implementation and verification](verification/recovery-authority.md)
now preserve accepted transactions in an independent checkpoint and SQLite
changeset journal. Controller schema 25 replays a stale or missing projection
before opening workers. Real process-kill and microVM tests preserve request and
attempt identities and later stop intent. Unrecognized worker histories remain
blocked. Worker schema 10 independently binds the accepted authority epoch and
rejects missing or different authority before controller initialization, even
when the restored controller predates schema 25. See
[binding verification](verification/authority-binding.md). Losing every retained
history witness remains a separate recovery requirement.

The [cross-machine cold restore](verification/cross-machine-restore.md) now passes
nine checks between the host and an isolated Linux VM. All 71 snapshot files
match their source hashes and modes. The source remains quiescent and fenced
while the target verifies and starts the restored instance, and original receipt
and volume identities survive. Both kernels share physical hardware, and absolute
state and release paths remain unchanged in that earlier run. The current
archive also passes [ten standalone relocation checks](verification/state-relocation.md)
with different package and state paths and the original source root absent on
the target. Unreachable sources with uncertain execution, cluster endpoint and
arbitrary installed-release relocation, external key/credential consumers, and
independent physical-host failure remain broader recovery requirements.

A further [fresh installed-destination restore](verification/installed-state-restore.md)
passes eleven checks with the inventory-format-3 archive. It preserves 74 snapshot
files and activates the restored state through the exact archive's generated
systemd unit and versioned executable at a new prefix. The source is a standalone
package; migration of existing multi-release installation histories remains open.
Physical-host qualification is deferred at the user's request.

Offline inventory format 3 reports accepted remote execution, pending history collection, unreleased management helpers, and retained named-volume dependencies. Remote provisioning, failure cleanup, and deletion cannot be cleared by controller-local disk receipts. It rejects projections behind accepted controller history and retains remote disk dependencies separately from local disks. The [remote-worker regression](verification/remote-recovery.md) covers controller shutdown, agent loss, unacknowledged stop, and confirmed termination. The [remote-volume checks](verification/remote-volume-recovery.md) also cover unattached storage and worker acknowledgements. This does not establish cluster disaster recovery or authorize failover from an unreachable worker.

Restore a controller backup into recovery mode. Inventory workers and reconcile live execution before scheduling, because a restored database can be older than running workloads. Test version upgrades with draining and a database backup; rollback must use a compatible schema or restore procedure.

The linked implementation evidence covers local application workflows, SSH
control, enrolled workers, proxy routing, and bounded recovery cases on
diagnostic Linux nodes. Physical-host pilot qualification, broader recovery,
and later tunnel and shared-workspace milestones remain open. Jailed-system
qualification is deferred. The shared-storage requirement comes from the
supplied use case; this review does not establish current sandbox-provider
limits. Completion of this document does not establish product readiness.

The [alpha.3 candidate](verification/alpha-native.md) passes 105 native checks
covering installed applications, persistent local volumes, SSH control, upgrades,
compatibility, and two-worker communication on this host. It includes safe
volume-removal replay after deletion and name reuse. Normal persistent-storage
acceptance is complete for that archive. Independent operator acceptance,
storage-stress and durability-fault qualification, and the physical-host pilot
remain open.
