# First alpha contract

Cell's first alpha makes ordinary application execution feel familiar to Docker
users, with Firecracker microVMs as the runtime. Services, jobs, and remote contexts
extend the same application workflow. AI agents are one application category.

The source version is `0.1.0-alpha.3`. A [tested candidate archive](../verification/alpha-native.md)
includes the volume-removal retry fix and passes normal persistent-storage
acceptance. Independent operator acceptance remains open.
[Release status](release-status.md) identifies historical archives and their exact
qualification. A new version string does not qualify a portable archive.

## Supported starting configuration

Use a Linux x86-64 host with usable KVM, systemd, and local storage. The first
installation path is an explicit diagnostic user service operated by one trusted
team. Its workloads must be trusted. Hostile-code containment is unqualified.
The service follows the user manager's lifetime. Configure server login lifetime
separately, as described in [installation](installation.md).

The invoking CLI also targets Linux x86-64. SSH API commands need OpenSSH on the
client, but no local daemon, KVM, Firecracker, or guest bundle. macOS and Windows
clients have no alpha qualification.

## Application inputs

Use Linux amd64 OCI images from anonymous public registries or local OCI imports.
Supported inputs include OCI manifests, Docker schema-2 manifests, and tar or gzip
layers. The runtime supplies its own kernel, guest agent, and builder. Applications
retain their entrypoint, command, environment, working directory, and user settings.

Private registry authentication, foreign layers, zstd layers, other guest operating
systems, devices, and privileged Docker options are outside this profile. Read the
[image contract](images.md) and [registry contract](registry.md) for exact limits.
There is no Dockerfile builder or requirement for a Docker daemon.

## Workflows to qualify

Run an HTTP application, a finite command, and an interactive shell through
`cell run`. Manage them with `ps`, `inspect`, logs, exec, copy, stop, start, and
removal. Starting retained storage cold-boots the application. It does not restore
process memory. Named volumes survive instance removal and have exclusive ownership.

Deploy the [HTTP service](../examples/alpha/web.toml) and
[finite job](../examples/alpha/job.toml) with `cell deploy FILE`. The examples pin
images already used by existing acceptance fixtures. Both examples pass local, SSH, and worker placement checks against the candidate
archive. Persistent-volume acceptance remains separate. Service readiness controls new connections.
Job reapply preserves its result. Unknown outcomes require explicit resolution
before work is repeated.

Control one owned server with an SSH context. Context creation saves a target and
does not install remote software. SSH host-key verification remains enabled.
A connection failure does not select another daemon. Read
[remote operation](remote.md) for forwarding and host SSH.

## Network boundaries and the cluster preview

An ordinary published port binds on the execution host and defaults to loopback.
Use `cell forward` to reach a declared application port through a local or SSH
context. This creates a client loopback listener. It is not a public reverse tunnel.

`egress = "none"` gives the application no outbound network. `"public"` permits
filtered public IPv4 access and DNS. It blocks private addresses and node services.
Published connections and management operations have their own authorized paths.
Do not infer private guest-to-guest connectivity from public egress.

Existing cluster commands are an experimental preview. One durable controller
coordinates enrolled workers over an operator-provided private routed network.
Worker control, image transfer, direct service ingress, and proxy channels are
separate from application egress. Cross-worker services use the declared ingress
and routing paths. A flat guest network and automatic application DNS discovery
are not part of the alpha contract.

Test multiple workers on this machine with separate network identities in isolated
VMs or network namespaces. Exercise controller and worker traffic, ingress, routing,
capacity rejection, and reconnection. Record whether workers share a kernel or
physical hardware. These checks establish functional behavior for that topology.
Independent physical-host failures and the full pilot fault matrix remain deferred.

## Release evidence

Use one identified archive for installation, repeated setup, application execution,
storage retention, local services and jobs, SSH control, recovery, and cleanup.
Record cold and warm startup separately. Keep source test results distinct from
native runtime acceptance and historical archives.

Follow [todo.md](../todo.md) for the alpha acceptance tasks. The wider
[plan](../plan.md) retains production containment, the full cluster pilot, shared
workspaces, public reverse tunnels, HA, snapshots, autoscaling, and other runtimes.
