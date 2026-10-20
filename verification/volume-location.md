# Volume ownership foundation

The controller catalogue now records an optional owning worker on each volume.
An absent worker preserves the existing controller-local meaning and JSON shape.
Controller schema 33 prevents earlier daemons from ignoring that ownership.
The worker journal remains at schema 20.

Creation receipts bind the worker along with allocation settings. Reusing a
request with another worker fails, including after reopening the database.
Provisioning slots are counted separately for each storage node. Mount
validation requires the volume owner to match the execution target. Internal
cluster placement selects only the owning worker and refuses mixed-node mounts,
controller-local disks, and unavailable owners instead of choosing replacement
storage. Controller-local formatting and deletion jobs ignore remote records,
as do their memory and disk reservations. Remote ownership inspection reports
unknown until a worker observation path exists.

The workspace test run passed 352 tests with one existing ignored test. Four
new tests cover receipt replay and per-node capacity, target validation and
legacy JSON, placement pinning, and exclusion from controller disk operations.
The logs are in `.artifacts/volume-location/tests.log`. Reproduce with:

```sh
cargo test --workspace --all-features --locked --offline -j2
```

Workspace Clippy passed for all targets and features with warnings denied.
Formatting and all 28 protocol-version consistency checks also passed. The
Clippy log is `.artifacts/volume-location/clippy.log`.

This report describes the initial internal foundation. Subsequent work connects
public remote creation, worker intents and observations, formatting, deletion,
and placement. See [remote volume verification](remote-volumes.md) for that
qualification. The separately qualified ingress archive predates these changes.
