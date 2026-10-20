# Finite job verification

The acceptance driver is [`scripts/test_jobs.py`](../scripts/test_jobs.py).
It uses the real CLI, a deterministic local OCI registry, image preparation,
and Firecracker through KVM. It needs the existing checksum-pinned builder
bundle and host Rust toolchain. Python runs with `uv`.

```sh
cargo test --workspace --all-features --locked -j 2
cargo clippy --workspace --all-targets --all-features --locked -j 2 -- -D warnings
cargo build --workspace --locked -j 2
uv run --no-project scripts/check_versions.py
uv run --no-project scripts/test_jobs.py \
  --cell target/debug/cell \
  --assets fixtures/builder/builder.json \
  --diagnostic-unjailed \
  --report-dir /tmp/cell-jobs-evidence
```

Use a fresh report directory. Diagnostic execution does not qualify jailer,
systemd, or cgroup containment. Those checks remain deferred.

The driver checks:

- Policy rejection before declaration creation or image acquisition.
- Actual success, nonzero and signal exits, and failed process creation.
- Retained output, completion, revision, instance, and run identities across
  reapply and controller loss.
- A live job continuing through controller loss and an unread deployment
  response with the same VM attempt and exactly one observed counter increment.
- Explicit retry with the same pinned image and private files, a separate run
  result, and replayable deployment and retry receipts.
- Prior result selection after another explicit run or workload-name reuse.
- Bounded known-failure retry to success and exhaustion without a budget reset.
- Timeout results after confirmed actual VM termination.
- Unknown outcomes after supervisor loss without automatic rerun, followed by
  acknowledged retry that fences the surviving VMM and preserves unknown history.
- Named-volume output surviving job removal and use by another job.
- Workload cleanup and termination of observed owned processes.

To exercise durable retry checkpoints, build with `--features fault-injection`
and pass `--faults`. The additional sequence restarts the controller during
backoff and capacity waits, verifies that stop cancels retries, then explicitly
reruns the job with a fresh budget. Capacity waiting consumes no attempt.
It also temporarily moves a termination-confirmed retained disk, proves that
the retry blocks without creating an empty disk, runs an unrelated job to
completion, then restores the original disk and resumes the retry.
Restore a normal build afterward.

Pass `--older /path/to/schema-15/cell` to test that an actual prior controller
rejects schema 16. The driver records both executable hashes, its own hash,
guest identities, selected run results, and process identities. Failed runs
retain their state directory. A passing run removes it after cleanup.

Unit tests also cover the transactional start/run-state commit, duplicate retry
requests, stale start suppression, manual stop fencing, preserved uncertainty
after stop, deletion result preservation, and cancellation of a pending retry.
The real-VM checks are required in addition to those store tests.

## Recorded evidence

The current job implementation passed 158 Rust tests, warning-denied Clippy,
formatting, and all 20 generated version checks. Real-KVM diagnostic reports:

| Report directory                     | Checks | Coverage                                                                                           |
| ------------------------------------ | -----: | -------------------------------------------------------------------------------------------------- |
| `/tmp/cell-jobs-final-normal`        |     13 | Finite lifecycle, results, retry, timeout, uncertainty, volumes, legacy rejection, cleanup         |
| `/tmp/cell-jobs-faults-final`        |     15 | The same contract plus interrupted backoff, capacity waits, and missing retained storage           |
| `/tmp/cell-jobs-live-recovery-final` |      2 | Invalid-policy boundary and live-job recovery after controller loss and unread response            |
| `/tmp/cell-jobs-final-workloads`     |     10 | Existing service lifecycle, reapply, publication, volumes, acquisition failure, and cleanup        |
| `/tmp/cell-jobs-final-updates`       |      7 | Existing service updates, pinned rollback, failed readiness, drain, exclusive volumes, and cleanup |

The normal executable is SHA-256
`d2171e8047084d8a1446fe67460078f7ced2bce3e714c11c05a1dcc67182dcaa`.
The fault executable is SHA-256
`2c32eaf59db3f69886d0f73214cc35daf94aa7e4114980dc2196281ccee599ae`.
The actual prior controller used for rejection testing is schema 15,
SHA-256 `9fe0fdf6d4a4118cca2f029647f65148baa3c1dd4814743bd0a47a48e9f1e783`.
The first two reports used driver SHA-256
`e093e9e0f967e0930a849009fc5bfb7b46f4e34439b3e9953ec115490c1c6bf4`.
The focused recovery case was added afterward and exercised separately with
`--recovery-only`; its report retains its exact driver source and hash.
The current driver includes that case in a complete run as well.
Each report records the guest bundle and observed process identities.
All five reports passed with no retained state directory or cleanup error.
An independent process-identity audit found no recorded process still alive;
its result is `/tmp/cell-jobs-verification-audit.json`.
These are diagnostic passes and do not qualify the deferred jailed system path.
