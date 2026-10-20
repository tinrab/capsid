# Attempt retention verification

The implemented contract is [attempt and log retention](../docs/retention.md).

## Reproduce

Use host Rust inside the locked development environment. Build the fixture
before the executable because fixture construction uses guest-specific features.

```sh
nix develop
uv run --no-project scripts/build_fixture.py
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j 2
uv run --no-project scripts/test_attempt_retention.py --diagnostic-unjailed \
	--report-dir /tmp/cell-retention-NEW
```

The driver accepts an independently built `--prepared` manifest and `--cell`
executable. It copies the executable into its private state before testing.
Use a fresh report directory for each run.

Build the fault executable in a separate target directory. Its accelerated
backoff applies only when the driver creates its owned fault flag.

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/var/tmp/cell-retention-fault-build \
	cargo build -p cell-cli --features fault-injection --locked -j 2
unshare --user --map-root-user --mount --propagation private \
	uv run --no-project scripts/test_attempt_retention.py \
	--cell /var/tmp/cell-retention-fault-build/debug/cell --faults \
	--metadata-pressure --diagnostic-unjailed \
	--report-dir /tmp/cell-retention-faults-NEW
```

The metadata-pressure case requires a private mount namespace with permission
to mount a 64 MiB tmpfs. It moves only the owned test controller database there,
verifies that its WAL uses that filesystem, and physically allocates a filler
file. Four MiB remain available. New attempt admission must fail while original
request replay, explicit stop, and removal still succeed. The driver copies the
database back before unmounting, including after failure.

## Coverage

The ordinary driver launches 24 real attempts through explicit starts, preserving
one writable disk. Each application writes more than the 64 KiB output limit.
It measures history rows, automatic-operation rows, worker journal rows,
attempt directories, disk-owner receipts, and database pages. The checks require
bounded retained counts, recent outcomes, truncated output tails, explicit 404s
for expired attempts, stable operator receipts, controller recovery, and actual
process death before final removal.

The fault driver uses automatic restart for the same sequence. It kills the
controller before collection, after durable file removal, and after the
controller commit. Each recovery must finish the same collection. It also
checks that a collected internal operation cannot be submitted as a new
operator start or stop.

The driver also withholds one old journal cleanup proof after actual termination.
Restart must wait at the history bound while an unrelated finite VM, explicit
stop, and inspection still work. After the original proof is restored with the
controller stopped, collection and explicit resume must recover.

On the constrained metadata filesystem, an automatic retry must preserve one
capacity-wait plan across controller loss without allocating another attempt.
The ordinary driver checks explicit start admission on the same filesystem.

Rust tests cover the history admission limit, durable collection counts,
operator replay, legacy policy receipt retention, collection batching across
large legacy histories, missing termination proof, live supervisor and VMM
protection, disk-reference retirement, preservation of newer disk owners, and
repeated collection.

## Recorded results

The schema-12 delivery passed these real-KVM checks:

| Check                                                                      | Result    | Report                                           |
| -------------------------------------------------------------------------- | --------- | ------------------------------------------------ |
| Explicit starts, bounded history, and constrained metadata storage         | 6 passed  | `/tmp/cell-retention-normal-final/report.json`   |
| Automatic starts, collection crashes, withheld proof, and storage pressure | 11 passed | `/tmp/cell-retention-faults-final/report.json`   |
| Retained-instance start and actual schema-11 upgrade                       | 13 passed | `/tmp/cell-retention-start-checked/report.json`  |
| Automatic removal, named volumes, and unknown-result cleanup               | 12 passed | `/tmp/cell-retention-remove-checked/report.json` |

The ordinary executable is
`3c1000e81f624e73a099fc9b86f6223cf45027a16bbc2f304a4856d9276e13e2`.
The fault executable is
`7726844f3d8488436fcbc26e8a877262d351e9e8af89fe891a88132036fb5eb6`.
Both retention reports used driver
`082ac97a9a0cecad612176280034fa664537768dd981a24ba0afd4ebf170dd18`.
The actual schema-11 executable is
`12017dcb76ff64e4db0d34e3e348d658adf009f784768faf01b4ace1b2219c3a`.

Both churn runs reached guest counter 24 and collected eight historical attempts.
Their final samples retained 15 historical rows, 16 worker records, 16 attempt
directories, and 16 disk-owner receipts. The automatic run retained 15 policy
operation records. The respective controller databases used 34 and 38 pages.
The constrained metadata filesystems had 4,194,304 available bytes when pressure
was applied. Both tests restored the database and unmounted their private tmpfs.

Workspace tests passed 133 cases in `/tmp/cell-retention-rust-verified.log`.
Clippy passed with warnings denied in `/tmp/cell-retention-clippy-verified.log`.
Formatting, Python lint and compilation, and all 15 generated protocol checks
also passed. The host tools were Rust 1.99.1, Firecracker 1.17.0, uv 0.11.21,
and Python 3.14.5.

The ordinary restart regression passed 15 checks in
`/tmp/cell-retention-restart-regression/report.json`, including the actual older
daemon, prior-boot decisions, and the real stable-running backoff interval.
That run used
`081604e34e16fb68d75c646ae35a404c8708202777e197ce37c4b56b06d681c1`,
before restoring the original missing-attempt diagnostic alongside its new
retention explanation. The retained-start regression and the Rust assertion for
that diagnostic passed on the final executable.

`/tmp/cell-retention-verification-audit.json` checks all five reports, the
current driver and executable hashes, and recorded process identities. It also
scans for remaining owned test controllers, supervisors, and VMMs. All recorded
processes were dead and no test runtime remained. Failed driver runs remain
available for inspection; their state was not deleted as proof of cleanup.

## Evidence limits

These checks run Firecracker with KVM in diagnostic mode. They do not qualify
jailed containment or a physical host reboot. Accelerated fault-test backoff
does not verify production backoff timing; [restart verification](restart.md)
covers the unchanged real 60-second stable-running interval separately.

The storage-pressure case exercises admission with remaining writable capacity.
It does not claim recovery from arbitrary writes after complete filesystem
exhaustion. The attempt bound applies per instance; named volumes, image cache,
operator receipts, and the number of retained instances have separate lifetimes.
