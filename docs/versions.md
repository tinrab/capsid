# Current protocol versions

Generated from Rust constants. Run `uv run --no-project scripts/check_versions.py`
to check this table, or add `--write` to regenerate it. Historical verification
reports retain the versions and executable hashes they actually exercised.

| Contract | Version | Source |
| --- | ---: | --- |
| Local API | 1 | [`VERSION`](../cell/src/api.rs) |
| Optional host peer networking | 2 | [`VERSION`](../cell-p2p/src/lib.rs) |
| Persistent peer identity | 1 | [`IDENTITY_VERSION`](../cell-p2p/src/lib.rs) |
| Private peer API | 3 | [`LOCAL_API_VERSION`](../cell-p2p/src/lib.rs) |
| Peer memory reservations | 2 | [`MEMORY_RESERVATION_VERSION`](../cell-p2p/src/lib.rs) |
| Enrolled peer bindings | 1 | [`VERSION`](../cell/src/cluster/peers.rs) |
| Local peer key activation | 1 | [`ACTIVATION_VERSION`](../cell/src/cluster/peers.rs) |
| Local warm sandbox pools | 1 | [`VERSION`](../cell/src/pool.rs) |
| Filesystem sandbox templates | 1 | [`VERSION`](../cell/src/template.rs) |
| Fresh template guest initialization | 1 | [`FILESYSTEM_TEMPLATE_VERSION`](../cell-protocol/src/lib.rs) |
| Publisher connection samples | 1 | [`METRICS_VERSION`](../cell/src/publication.rs) |
| Session checkpoint manifests | 1 | [`VERSION`](../cell/src/checkpoint.rs) |
| Guest session checkpoint | 1 | [`VERSION`](../cell-protocol/src/checkpoint.rs) |
| Managed secret environments | 1 | [`ENVIRONMENT_VERSION`](../cell/src/secrets.rs) |
| Offline recovery inventory | 3 | [`INVENTORY_VERSION`](../cell/src/recovery.rs) |
| Attachment relay metadata | 3 | [`VERSION`](../cell/src/cluster/proxy/relay.rs) |
| Outbound worker registration | 1 | [`VERSION`](../cell/src/cluster/outbound.rs) |
| Direct attachment grants | 3 | [`VERSION`](../cell/src/cluster/attachments/direct.rs) |
| Enrolled proxy routes | 1 | [`VERSION`](../cell/src/cluster/proxy/routes.rs) |
| Broker credential delivery | 1 | [`CREDENTIAL_VERSION`](../cell/src/egress/grants.rs) |
| Enrolled network authority | 2 | [`VERSION`](../cell/src/cluster/egress.rs) |
| Node destination protection | 1 | [`VERSION`](../cell/src/egress/protection.rs) |
| Attempt network lease | 1 | [`LEASE_VERSION`](../cell/src/egress/linux.rs) |
| Controller database | 1 | [`CONTROLLER_SCHEMA_VERSION`](../cell/src/store.rs) |
| Worker journal | 1 | [`WORKER_SCHEMA_VERSION`](../cell/src/store.rs) |
| Worker execution commands | 7 | [`VERSION`](../cell/src/execution.rs) |
| Cluster registry | 1 | [`REGISTRY_SCHEMA_VERSION`](../cell/src/cluster.rs) |
| Cluster trust record | 1 | [`TRUST_VERSION`](../cell/src/cluster.rs) |
| Direct service ingress | 2 | [`VERSION`](../cell/src/cluster/ingress.rs) |
| Remote local volumes | 2 | [`VERSION`](../cell/src/remote_volumes.rs) |
| Supervisor snapshot | 1 | [`SNAPSHOT_VERSION`](../cell/src/supervisor.rs) |
| Disk ownership group | 1 | [`GROUP_VERSION`](../cell/src/disk.rs) |
| Application guest protocol | 2 | [`VERSION`](../cell-protocol/src/lib.rs) |
| Builder bundle | 9 | [`BUNDLE_SCHEMA_VERSION`](../cell-image/src/builder.rs) |
| Builder control protocol | 2 | [`BUILDER_PROTOCOL_VERSION`](../cell-image/src/builder.rs) |
| TCP forwarding | 1 | [`VERSION`](../cell-protocol/src/forwarding.rs) |
| SSH transport | 1 | [`VERSION`](../cell/src/client/ssh/framing.rs) |
| Guest egress | 1 | [`EGRESS_VERSION`](../cell-protocol/src/lib.rs) |
| Private networking | 1 | [`PRIVATE_NETWORK_VERSION`](../cell-protocol/src/lib.rs) |
| Interactive execution | 1 | [`VERSION`](../cell-protocol/src/session.rs) |
| File copy | 1 | [`VERSION`](../cell-protocol/src/copy.rs) |
| Volume mounting | 1 | [`VERSION`](../cell-protocol/src/volume.rs) |
| Workspace storage service | 2 | [`VERSION`](../cell-protocol/src/workspace.rs) |
| Dynamic workspace mounts | 2 | [`MOUNT_VERSION`](../cell-protocol/src/workspace.rs) |
| Service publication | 1 | [`VERSION`](../cell/src/publication.rs) |
| Application readiness | 1 | [`VERSION`](../cell-protocol/src/readiness.rs) |

Every role, helper, and CLI is built from one version of Cell. State files and
protocols accept exactly their current version; there are no upgrade paths.
