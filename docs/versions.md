# Current protocol versions

Generated from Rust constants. Run `uv run --no-project scripts/check_versions.py`
to check this table, or add `--write` to regenerate it. Historical verification
reports retain the versions and executable hashes they actually exercised.

| Contract                      | Version | Source                                                     |
| ----------------------------- | ------: | ---------------------------------------------------------- |
| Cluster protocol              |       2 | [`CLUSTER`](../cell/src/versions.rs)                       |
| Durable state                 |       2 | [`STATE`](../cell/src/versions.rs)                         |
| Local API                     |       1 | [`VERSION`](../cell/src/api.rs)                            |
| Optional host peer networking |       2 | [`VERSION`](../cell-p2p/src/lib.rs)                        |
| Persistent peer identity      |       1 | [`IDENTITY_VERSION`](../cell-p2p/src/lib.rs)               |
| Private peer API              |       3 | [`LOCAL_API_VERSION`](../cell-p2p/src/lib.rs)              |
| Peer memory reservations      |       2 | [`MEMORY_RESERVATION_VERSION`](../cell-p2p/src/lib.rs)     |
| Application guest protocol    |       3 | [`VERSION`](../cell-protocol/src/lib.rs)                   |
| Builder bundle                |       9 | [`BUNDLE_SCHEMA_VERSION`](../cell-image/src/builder.rs)    |
| Builder control protocol      |       2 | [`BUILDER_PROTOCOL_VERSION`](../cell-image/src/builder.rs) |

Every role, helper, and CLI is built from one version of Cell. State files and
protocols accept exactly their current version; there are no upgrade paths.
