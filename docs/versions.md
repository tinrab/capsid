# Current protocol versions

Generated from Rust constants. Run `uv run --no-project scripts/check_versions.py`
to check this table, or add `--write` to regenerate it. Historical verification
reports retain the versions and executable hashes they actually exercised.

| Contract | Version | Source |
| --- | ---: | --- |
| Optional host peer networking | 2 | [`VERSION`](../cell-p2p/src/lib.rs) |
| Persistent peer identity | 1 | [`IDENTITY_VERSION`](../cell-p2p/src/lib.rs) |
| Private peer API | 3 | [`LOCAL_API_VERSION`](../cell-p2p/src/lib.rs) |
| Peer memory reservations | 2 | [`MEMORY_RESERVATION_VERSION`](../cell-p2p/src/lib.rs) |
| Enrolled peer bindings | 1 | [`VERSION`](../cell/src/cluster/peers.rs) |
| Local peer key activation | 1 | [`ACTIVATION_VERSION`](../cell/src/cluster/peers.rs) |
| Template-backed local services | 1 | [`TEMPLATE_SERVICE_VERSION`](../cell/src/workload.rs) |
| Template-backed local finite jobs | 1 | [`TEMPLATE_JOB_VERSION`](../cell/src/workload.rs) |
| Local warm sandbox pools | 1 | [`VERSION`](../cell/src/pool.rs) |
| Filesystem sandbox templates | 1 | [`VERSION`](../cell/src/template.rs) |
| Fresh template guest initialization | 1 | [`FILESYSTEM_TEMPLATE_VERSION`](../cell-protocol/src/lib.rs) |
| Local service autoscaling | 4 | [`VERSION`](../cell/src/autoscale.rs) |
| Local HTTP publications | 1 | [`HTTP_VERSION`](../cell/src/publication.rs) |
| Publisher connection samples | 1 | [`METRICS_VERSION`](../cell/src/publication.rs) |
| Session checkpoint manifests | 1 | [`VERSION`](../cell/src/checkpoint.rs) |
| Guest session checkpoint | 1 | [`VERSION`](../cell-protocol/src/checkpoint.rs) |
| Standalone reverse tunnels | 1 | [`VERSION`](../cell/src/tunnel.rs) |
| Managed secret environments | 1 | [`ENVIRONMENT_VERSION`](../cell/src/secrets.rs) |
| Managed secret service configuration | 1 | [`MANAGEMENT_VERSION`](../cell/src/secrets.rs) |
| Offline recovery inventory | 3 | [`INVENTORY_VERSION`](../cell/src/recovery.rs) |
| Attachment relay metadata | 3 | [`VERSION`](../cell/src/cluster/proxy/relay.rs) |
| Outbound worker registration | 1 | [`VERSION`](../cell/src/cluster/outbound.rs) |
| Direct attachment grants | 3 | [`VERSION`](../cell/src/cluster/attachments/direct.rs) |
| Worker delegated attachments | 4 | [`DIRECT_CAPABILITY`](../cell/src/cluster/attachments.rs) |
| Enrolled proxy routes | 1 | [`VERSION`](../cell/src/cluster/proxy/routes.rs) |
| Restricted network catalogue | 1 | [`VERSION`](../cell/src/egress/access.rs) |
| Restricted execution grants | 1 | [`VERSION`](../cell/src/egress/grants.rs) |
| Broker credential delivery | 1 | [`CREDENTIAL_VERSION`](../cell/src/egress/grants.rs) |
| Enrolled network authority | 2 | [`VERSION`](../cell/src/cluster/egress.rs) |
| Node destination protection | 1 | [`VERSION`](../cell/src/egress/protection.rs) |
| Attempt network lease | 4 | [`LEASE_VERSION`](../cell/src/egress/linux.rs) |
| Controller database | 58 | [`CONTROLLER_SCHEMA_VERSION`](../cell/src/store.rs) |
| Worker journal | 31 | [`WORKER_SCHEMA_VERSION`](../cell/src/store.rs) |
| Worker execution commands | 7 | [`VERSION`](../cell/src/execution.rs) |
| Cluster registry | 8 | [`REGISTRY_SCHEMA_VERSION`](../cell/src/cluster.rs) |
| Cluster trust record | 1 | [`TRUST_VERSION`](../cell/src/cluster.rs) |
| Direct service ingress | 2 | [`VERSION`](../cell/src/cluster/ingress.rs) |
| Remote local volumes | 2 | [`VERSION`](../cell/src/remote_volumes.rs) |
| Supervisor snapshot | 6 | [`SNAPSHOT_VERSION`](../cell/src/supervisor.rs) |
| Disk ownership group | 2 | [`GROUP_VERSION`](../cell/src/disk.rs) |
| Application guest protocol | 2 | [`VERSION`](../cell-protocol/src/lib.rs) |
| Builder bundle | 9 | [`BUNDLE_SCHEMA_VERSION`](../cell-image/src/builder.rs) |
| Builder control protocol | 2 | [`BUILDER_PROTOCOL_VERSION`](../cell-image/src/builder.rs) |
| TCP forwarding | 1 | [`VERSION`](../cell-protocol/src/forwarding.rs) |
| TCP attachment | 2 | [`TCP_ATTACHMENT_VERSION`](../cell/src/client.rs) |
| Private peer data attachment | 1 | [`PEER_DATA_VERSION`](../cell/src/client.rs) |
| SSH transport | 1 | [`VERSION`](../cell/src/client/ssh/framing.rs) |
| Guest egress | 1 | [`EGRESS_VERSION`](../cell-protocol/src/lib.rs) |
| Private networking | 1 | [`PRIVATE_NETWORK_VERSION`](../cell-protocol/src/lib.rs) |
| Interactive execution | 1 | [`VERSION`](../cell-protocol/src/session.rs) |
| File copy | 1 | [`VERSION`](../cell-protocol/src/copy.rs) |
| Worker management intent | 1 | [`VERSION`](../cell/src/remote_management.rs) |
| Volume mounting | 1 | [`VERSION`](../cell-protocol/src/volume.rs) |
| Workspace storage service | 2 | [`VERSION`](../cell-protocol/src/workspace.rs) |
| Dynamic workspace mounts | 2 | [`MOUNT_VERSION`](../cell-protocol/src/workspace.rs) |
| Workspace data routes | 1 | [`VERSION`](../cell/src/workspace/data.rs) |
| Automatic removal | 1 | [`AUTO_REMOVE_VERSION`](../cell/src/domain.rs) |
| Declarative workloads | 9 | [`VERSION`](../cell/src/workload.rs) |
| Service publication | 1 | [`VERSION`](../cell/src/publication.rs) |
| Service route fencing | 1 | [`FENCING_VERSION`](../cell/src/publication.rs) |
| Service route sets | 2 | [`ROUTE_SET_VERSION`](../cell/src/publication.rs) |
| Service publisher snapshot | 3 | [`SNAPSHOT_VERSION`](../cell/src/publication.rs) |
| Service updates | 4 | [`UPDATE_VERSION`](../cell/src/workload.rs) |
| Finite jobs | 3 | [`VERSION`](../cell/src/job.rs) |
| Finite job groups | 1 | [`VERSION`](../cell/src/job_group.rs) |
| Automatic restart | 1 | [`VERSION`](../cell/src/restart.rs) |
| Attempt retention | 1 | [`VERSION`](../cell/src/retention.rs) |
| Application readiness | 1 | [`VERSION`](../cell-protocol/src/readiness.rs) |

A newer controller schema prevents an older daemon from ignoring durable policy
or ownership. Guest feature capabilities are independent of that database schema.
A passing protocol check does not establish compatibility or host qualification.
