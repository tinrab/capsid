# Preparation interruption verification

The transfer, layer-application, publication, cleanup, and worker-boundary
recovery checklist items now have a passing 74-check audit. All 156 unique
recorded process identities had ended. Runtime sources and persistent formats
are unchanged.

## Qualified cases

| Report                 | Checks | Scope                                                                                                          |
| ---------------------- | -----: | -------------------------------------------------------------------------------------------------------------- |
| `recovery`             |     11 | Partial upload, controller loss during actual layer application, VMM loss, fresh recovery, and partial cleanup |
| `guard-loss`           |     21 | Worker loss at all nine host checkpoints, replay identity, and unknown ownership after lifetime-guard loss     |
| `formatter`            |      8 | Real formatter termination, the unchanged 60-second deadline, supervisor loss, and recovery                    |
| Retained `image-fault` |     18 | Lost import responses, controller replacement, publication, canonical commit, and collection races             |
| Retained deadline pair |     16 | Both unchanged 300-second deadlines, escaped descendants, typed failure, and cleanup                           |

The first 40 checks are fresh. The remaining 34 reuse the exact fault
executable from the earlier [concurrency](image-concurrency-refresh.md) and
[resource](preparation-resource-refresh.md) qualifications. Its SHA-256 is
`9335f5d7c588c0b3a69d94275028e4e581df051c290904ec39eea58f28a16eab`.
`audit_builder_pipeline.py` verifies all six reports and both deadline
evidence sets through `.artifacts/recovery-ready/audit-manifest.json`.
The result is retained in `audit.json`.

## Actual transfer and filesystem interruptions

[`test_preparation_recovery.py`](../scripts/test_preparation_recovery.py)
sends only a prefix of a valid OCI archive and confirms those bytes exist in
owned staging while no content-addressed object exists. It kills the
controller and retries the full transfer. That normal write reaps the dead
lease, verifies the complete checksum, converts the image, and runs it.
Dead leases are collected on cache writes or collection; the test does not
require idle collection after restart.

The layer-application fixture adds a marker and 128 MiB of nonzero payload.
A trusted guest wrapper waits until the marker's actual contents are readable
and the real umoci process is alive, then reports that witness on the console.
A host wrapper uses Firecracker's documented
[block-device rate limiter](https://github.com/firecracker-microvm/firecracker/blob/main/docs/api_requests/patch-block.md)
to keep work-disk I/O slow enough to observe partial application. It writes a
separate configuration file and preserves Cell's read-only generated config.
The instrumented builder uses the real pinned umoci and existing validation.

The test restarts the controller while that real unpacker is active and
requires the same worker, VMM, preparation, and attempt. It then kills the
VMM. No partial image may be published, and staging is removed after confirmed
termination. Same-ID replay preserves the interrupted failure. A fresh request
rebuilds the layers and runs a checksum probe against the complete payload.

For cleanup, the test holds the worker before completion and removes write
permission from its owned input directory. Actual cleanup deletes the VM
directory, then fails to unlink the input. The test observes
`termination_confirmed`, the retained input, and the real permission error.
After controller loss and restored permissions, recovery finishes cleanup
under the same preparation and attempt and replays the same committed image.
Repeated collection releases all cache reservations and transfer leases.

## Worker and authority loss

The guard-loss driver kills the actual worker at `builder_preparation`,
`builder_formatter_authorized`, `builder_formatter_spawned`,
`builder_formatter_recorded`, `builder_formatter_reaped`, `builder_resolved`,
`builder_publication`, `builder_cached`, and `builder_ready`.
Each case requires the living lifetime guard to reap its tree before cleanup,
then verifies same-ID replay and collects the unused data.

The observed outcome depends on durable completion and authority:

| State at loss                                                        | Recovery                                                                  |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| Controller lost, worker and guard alive                              | Adopt the same execution                                                  |
| Worker lost before its ready snapshot, guard reaps the tree          | Preserve `interrupted` on the original request                            |
| Worker lost after its committed ready snapshot, guard reaps the tree | Preserve and run the original completed image                             |
| Lifetime guard lost without a terminal receipt                       | Retain unknown state, ownership, staging, and protected committed content |

This follows the [existing retry contract](../docs/images.md#cache-identities-and-recovery).
Original failed requests stay failed. Fresh IDs recover known failures.
The controlled unknown fixture is removed externally only after its recorded
processes end; that teardown does not claim product collection of unknown work.

The legacy-controller check is optional and was not run. Its report records
`legacy_controller_guard_exercised: false` and names the skipped check.
The genuine older binary was deleted to save space. The native predecessor
upgrade gate remains open.

## Reproduce and retained files

Build an instrumented guest bundle using the host Rust toolchain:

```sh
nix develop --command uv run --no-project scripts/build_builder.py \
	--unpacker-wrapper guest/umoci-progress --output /path/to/test-guests
cargo build -p cell-cli --features fault-injection --locked
cargo build -p cell --example disk_lease --locked
nix develop --command uv run --no-project scripts/test_preparation_recovery.py \
	--cell target/debug/cell --probe target/debug/examples/disk_lease \
	--assets /path/to/test-guests/builder.json --diagnostic-unjailed \
	--report-dir /path/to/new-recovery-report
```

Run the guard-loss and formatter drivers with the ordinary native guest bundle.
The guard-loss driver accepts `--older` only when a genuine incompatible
controller is available. Restore the normal CLI with
`cargo build -p cell-cli --locked` after fault testing.

`.artifacts/recovery-ready` retains reports, exact driver and wrapper
snapshots, source identities, logs, and the audit. The instrumented guest
manifest and ordinary release manifest are saved separately. Earlier fixture
attempts are retained under `failed-*` and excluded from passing counts;
their recorded processes ended and their owned state was removed.
Duplicate package extraction, test guest disks, and the fault executable copy
are removed after qualification to save space.

Python lint and formatting, Rust formatting, and diff whitespace checks pass.
These are diagnostic functional KVM results. Containment, predecessor
compatibility, host reboot, and separate-machine qualification remain separate.
