<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/logo-text-light.svg">
    <source media="(prefers-color-scheme: light)" srcset="./assets/logo-text-dark.svg">
    <img height="200" src="./assets/logo-text.svg" alt="Capsid">
  </picture>
</p>

<p align="center">
    Universal workload orchestrator.
</p>

<div align="center">
🚧 WORK IN PROGRESS 🚧
</div>

## Crates

### Shared definitions

- [capsid-protocol](./capsid-protocol): Versioned, size-bounded messages between the Capsid host and its guest agent.
- [capsid-model](./capsid-model): Types that Capsid's CLI, host, and manifests share: IDs, instance specs, lifecycle states, and API messages, with validation.
- [capsid-oci-spec](./capsid-oci-spec): OCI image and distribution data models, with validation.
- [capsid-image](./capsid-image): OCI image selection, validation, and layer unpacking, shared by the Capsid host and its image builder.
- [capsid-registry](./capsid-registry): A read-only OCI registry client for Capsid, anonymous or with credentials.
- [capsid-file](./capsid-file): Bounded file snapshots and descriptor-rooted writes behind capsid cp.
- [capsid-raft](./capsid-raft): A replicated command log on openraft and SQLite, for Capsid controllers.
- [capsid-p2p](./capsid-p2p): Peer networking between Capsid hosts over libp2p, with relays for hosts behind firewalls.
- [capsid-relay](./capsid-relay): Thread-based TCP relays and a connection pool that carry forwarded streams over Capsid guest channels.

### Guest programs

- [capsid-guest](./capsid-guest): Code that the Capsid guest programs share: boot configuration, the host channel, and the guest error type.
- [capsid-agent](./capsid-agent): The init process and application supervisor that runs as PID 1 in every Capsid guest.
- [capsid-builder](./capsid-builder): Unpacks OCI images into root filesystem disks inside a Capsid builder VM.
- [capsid-workspace](./capsid-workspace): The guest service that stores Capsid's shared workspaces and serves them over confined SFTP sessions.

### Host primitives

- [capsid-host](./capsid-host): Linux host primitives that the Capsid crates share: durable files, the state layout, processes, systemd units, and stream relays.
- [capsid-identity](./capsid-identity): Cluster identity for Capsid: a certificate authority, member and grant certificates, and TLS configurations.
- [capsid-runtime](./capsid-runtime): Runs Capsid instances as Firecracker microVMs, as gVisor sandboxes, as Docker containers, or as host processes in a user namespace.
- [capsid-task](./capsid-task): The command line with which the Capsid binary re-executes itself as a supervisor, preparer, or network helper.
- [capsid-client](./capsid-client): The HTTP client for the Capsid daemon API, over its Unix socket, HTTPS, or SSH.
- [capsid-egress](./capsid-egress): Controls what Capsid guests reach on the network: access policies, grants, the egress gateway, and a pinning DNS resolver.

### Storage and errors

- [capsid-database](./capsid-database): The schema migrations, record encoding, errors, and transaction helpers that Capsid's SQLite databases share.
- [capsid-placement](./capsid-placement): Chooses the worker for a Capsid instance from node capacity, reservations, and labels.
- [capsid-authority](./capsid-authority): The Capsid controller's SQLite database, replicated between controllers over Raft.
- [capsid-image-catalog](./capsid-image-catalog): The catalog of a Capsid host's prepared images, with journals of registry pulls and cache prunes.
- [capsid-worker-journal](./capsid-worker-journal): A Capsid worker's journal: its membership, the attempts it runs and their history, and deliveries from controllers.
- [capsid-store](./capsid-store): The Capsid controller's records in its replicated database, with request receipts and the recovery database.
- [capsid-error](./capsid-error): The error type of the Capsid host crates, whose category sets the HTTP status of a reply.
- [capsid-fault](./capsid-fault): Fault-injection points for Capsid's acceptance suites, compiled out unless their feature is on.

### Node runtime

- [capsid-attempt](./capsid-attempt): The records of one Capsid instance attempt that the worker and the VM supervisor share.
- [capsid-artifact](./capsid-artifact): The content-addressed cache where a Capsid host keeps prepared images and other artifacts.
- [capsid-bundle](./capsid-bundle): Content-addressed code bundles that Capsid stages into guests before launch.
- [capsid-disk](./capsid-disk): Instance and volume disks for Capsid: sparse backing files, ext4 formatting, and the leases that guard them.
- [capsid-network](./capsid-network): Network namespaces for Capsid guests, with uplinks and nftables egress and protection rules.
- [capsid-publication](./capsid-publication): Publishes Capsid guest ports on the host, with HTTP and TCP forwarders into the guest.
- [capsid-quorum](./capsid-quorum): What Capsid's replicated storage shares: the generations that fence replicas, majorities, claims, requests to every replica, and each worker's table of stores.
- [capsid-checkpoint](./capsid-checkpoint): Captures and restores Firecracker VM state for Capsid checkpoints, forks, and moves.
- [capsid-transfer](./capsid-transfer): Moves Capsid disk images and checkpoints between hosts in resumable extents.
- [capsid-volume](./capsid-volume): Named Capsid volumes: provisioning, backups, and moves between hosts.
- [capsid-supervisor](./capsid-supervisor): The Capsid VM supervisor, a process that boots one instance attempt, monitors it, and handles its boot snapshot.
- [capsid-preparation](./capsid-preparation): Turns OCI images into bootable Capsid disks: registry pulls, the builder VM, and cache pruning.

### Cluster

- [capsid-cluster-protocol](./capsid-cluster-protocol): The wire protocol between Capsid nodes: routes, size limits, and enrollment, renewal, and session messages.
- [capsid-membership](./capsid-membership): A Capsid node's side of cluster membership: enrollment, certificate renewal and recovery, and peer networking.
- [capsid-cluster-registry](./capsid-cluster-registry): The Capsid controller's records of cluster members: enrollment tokens, certificates, sessions, and relays.
- [capsid-egress-authority](./capsid-egress-authority): The local service that a Capsid worker's egress gateway asks for grants, accounting, and credentials.
- [capsid-attachment](./capsid-attachment): Connects Capsid clients to a process, port, or workspace on any worker, through brokered tickets or direct grants.
- [capsid-proxy](./capsid-proxy): Capsid service proxies, which carry connections to guest ports on workers along routes a controller assigns.

### Worker and controllers

- [capsid-worker](./capsid-worker): A Capsid worker, which admits instances against host capacity, launches them through VM supervisors, and reconciles them.
- [capsid-controller](./capsid-controller): The Capsid control actor's request loop, which runs requests one at a time against the controller's state.
- [capsid-recovery](./capsid-recovery): Checks a Capsid node's state after a restart and inventories what a lost worker left behind.
- [capsid-job](./capsid-job): Capsid jobs, job groups, and function runs: placing them on workers and recording how they finish.
- [capsid-relocation](./capsid-relocation): Moves Capsid sandboxes between workers and restarts them after a worker fails, with checkpoints.
- [capsid-workload](./capsid-workload): Capsid workloads and sandbox pools: revisions, rolling updates, autoscaling, and published services.
- [capsid-workspace-host](./capsid-workspace-host): The host side of Capsid's shared workspaces: storage, mounts, and the gateway that guests reach them through.
- [capsid-guest-gateway](./capsid-guest-gateway): Handles the calls a Capsid guest makes to its host, such as starting child sandboxes and opening attachments.
- [capsid-cluster](./capsid-cluster): The Capsid controller's server for cluster members, and the agent every enrolled worker runs.
- [capsid-api](./capsid-api): The Capsid daemon's HTTP API on a Unix socket and over TLS, with API tokens, roles, and authorization.

### Binaries

- [capsid-daemon](./capsid-daemon): Wires the Capsid host service together: the daemon, its periodic work, helper processes, and doctor checks.
- [capsid](./capsid): Universal workload orchestrator.
