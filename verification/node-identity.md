# Persistent node identity and inspection

`cell node inspect` reports the selected standalone worker's persistent ID,
current kernel boot ID, configured runtime, and observed CPU, memory, and storage
capacity. Both local and SSH contexts use `GET /v1/node` through the existing
protected management transport. The command does not enroll a worker or grant a
scheduling reservation. User-facing behavior is described in [nodes.md](../docs/nodes.md).

## Identity ownership

Three storage choices were considered:

| Location                    | Recovery consequence                                                                        |
| --------------------------- | ------------------------------------------------------------------------------------------- |
| Controller projection       | A stale or missing controller can replace the worker's identity.                            |
| Separate node identity file | Identity publication and execution journal migration need separate crash handling.          |
| Worker journal              | Identity and journal migration commit together, independently of controller reconstruction. |

Worker schema 11 uses the worker journal. Its singleton ID is a distinct
`NodeId`, separate from instance, attempt, authority epoch, and boot identities.
Migration preserves schema-10 authority binding and execution records. Failure
to insert the ID rolls back the schema migration. Modern state with a missing
table, missing row, or malformed ID refuses startup before opening controller
state. Fresh empty state still initializes normally.

The ID follows retained worker storage. A complete cold restore preserves it;
it is not an independent-host cloning mechanism. Cluster enrollment must detect
duplicate identities and fence old execution. Enrollment remains unimplemented.

## Verification

All 255 workspace tests pass with all features. Clippy passes with warnings
denied. Four added unit tests cover stable identity across controller rebuild,
legacy migration with retained authority and execution records, failed identity
publication, and refusal to regenerate damaged modern identities.

`scripts/test_node_identity.py` runs an actual worker-10 release first and keeps
its real microVM running while upgrading to worker 11. Seven checks cover:

- Migration without replacing the VM or changing its private guest data.
- Stable identity and actual boot/runtime/capacity observations.
- Controller SIGKILL and restart with the same node and attempt.
- Missing-controller reconstruction with the same node and surviving execution.
- Two distinct node IDs on one kernel.
- Real OpenSSH selecting the server instead of an active local decoy context.
- Explicit failure for an unavailable server without falling back to that decoy.

The SSH fixture uses loopback on one kernel. This test does not repeat the
earlier independent-kernel acceptance or qualify another client operating system.
All VM checks use explicit diagnostic execution, with no jailer-containment claim.

The portable archive and reports are under `.artifacts/node-identity-ready`.
The archive is 37,715,631 bytes, SHA-256
`f1f87761a0c72af6fe8f3d8110f436791fe4b8932b71ef6bd247448adabd8eb8`.
The native node report uses the packaged executable without an override.
Its static CLI SHA-256 is
`174b02d5b8a3421a4975a7c736e2dd79979182d4408382502a92f865732cc694`.
The older release is the actual retained controller-25, worker-10 archive,
SHA-256 `69bc72475819f4568841d5b2acc474f1caaddacf6e34f23dee14c34dce159233`.

The same package passes three authority-binding checks, six controller-recovery
checks, 17 cold-restore and inventory checks, 13 installer-format checks, and
30 upgrade checks across all six interruption points. These and the seven node
checks total 76. All 99 distinct observed process identities have ended.
Temporary test state and duplicate unpacked build inputs have been removed.
Source snapshots, reports, the old archive, and the qualified new archive remain.

The working-driver trials exposed test setup errors before production behavior
was exercised: an absent state directory and a builder socket path beyond its
existing length limit. The final driver creates its owned directories and uses
a short state path. Failed logs remain; their temporary state has been removed.

The retained audit checks archive and executable hashes, frozen source and
driver snapshots, all native suite results, and recorded process identities:

```sh
uv run python .artifacts/node-identity-ready/audit.py
```

Later edits can change the current source. The audit reports whether it still
matches the qualified source snapshot; the archive remains the subject of the
recorded native results.
