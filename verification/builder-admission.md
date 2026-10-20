# Shared builder and application admission

Application and builder admission now count the same memory and temporary-disk
promises. The previous implementation shared memory budgets but checked only
current free disk before launching an application. An application could
consume space already promised to an admitted builder that had not allocated
its scratch files. Builders likewise did not account for pending application
disk allocation.

## Resource ownership

`admission::Reservations` carries memory in MiB and disk space in bytes. Both
admission paths include a 512 MiB host headroom allowance. Inclusive boundary
checks use checked arithmetic; overflow cannot make a request fit.

- Active and unknown image preparations retain their complete builder memory
  and temporary-disk budgets until termination is established.
- Pending, running, and unknown applications retain their memory budget until
  their worker journal records termination. Disk admission counts the part of
  their private backing that has not physically allocated yet. Existing backing
  already reduces filesystem free space and is not charged a second time.
- Active file-management jobs retain memory and bounded staging space, including
  their selected kernel and runtime copies. Historical terminated jobs no longer
  add staging reservations to later jobs.
- Volume provisioning retains its existing memory and outstanding-allocation
  accounting. Other admission paths now include those promises too, without
  adding them twice when creating another volume.

The actor refreshes auxiliary ownership before allocation decisions and before
background reconciliation. Restart reconciliation recomputes reservations from
persisted instance records after committing a new attempt, including future
disk allocation. No new durable format, protocol, guest bundle, or preparation
recipe is needed for this derived accounting correction.

Unreadable ownership invalidates the cached budget. New admission fails closed
until the state can be inspected again. Exec and stop remain usable, and an
existing request can replay its original receipt. A failed reservation read
cannot leave a previously smaller budget usable for new allocation.

Memory admission combines declared budgets against host total memory and
checks available memory before launch. These are admission checks in the
diagnostic backend. They do not establish host containment or prevent unrelated
host processes from consuming resources.

## Reproduced failure

[`test_builder_admission.py`](../scripts/test_builder_admission.py) launches an
owned user and mount namespace. Before mounting anything, it verifies that
both namespace identities differ from the invoking process. The namespace
contains a 5 GiB tmpfs for node storage and a private `/proc/meminfo` view.
Changing that view exercises admission thresholds without exhausting host RAM
or changing host memory counters or mounts.

The baseline starts an application VM and pauses an image worker before any
scratch allocation. It selects an application disk that fits current free
space plus headroom but overlaps the builder's reservation. The old controller
admits that application. Its actual supervisor stops at a pre-allocation
checkpoint; the fixture records its identity and not-started VMM, confirms
that no private backing exists, and terminates it before releasing the
checkpoint. The baseline never allocates the large candidate disk.

The result is `reproduced`, not passing resource-accounting evidence for the
old executable. The corrected build rejects that candidate at admission.

## Qualification coverage

The corrected-build fixture checks:

1. Applications cannot consume an active builder's unallocated disk promise.
2. Application memory admission includes the builder and an existing application.
3. Controller restart preserves both promises and the original builder.
4. The original builder completes and its imported application runs.
5. A pending application disk keeps another builder queued across restart.
6. Application termination releases that disk promise for the same queued attempt.
7. A pending application memory budget keeps a builder queued across restart.
8. Termination releases memory for the same queued builder attempt.
9. Guard loss leaves an unknown builder holding both resource dimensions.
10. Replaying the unknown request preserves its resource ownership.
11. Unreadable owner metadata blocks new admission while exec, stop, and receipt
    replay remain usable.
12. Restoring the metadata permits retained-instance start with the reservations
    intact.

At the memory boundary, the existing application reserves 256 MiB, the held
application another 256 MiB, and the builder 384 MiB. With 512 MiB headroom,
the combined requirement is 1,408 MiB. A private counter of 1,407 MiB holds the
builder in its queue. The Rust boundary test verifies that the exact 1,408 MiB
threshold fits and one MiB less does not. That test also checks the exact disk
byte boundary. A second test rejects arithmetic overflow.

The fixture archives its exact driver and process observer. It removes its
controlled unknown-operation fixture externally only after observing owned
process death; product recovery deliberately retains the unknown operation.
That external teardown is not evidence of product garbage collection.

Run with host Rust and the development flake tools:

```sh
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
cargo build -p cell --example disk_lease --locked
uv run --no-project scripts/test_builder_admission.py \
    --cell target/faults/debug/cell \
    --probe target/debug/examples/disk_lease \
    --assets fixtures/builder/builder.json \
    --prepared fixtures/hello/prepared.json \
    --diagnostic-unjailed --report-dir /tmp/cell-admission-new
```

Choose a fresh report directory. Baseline reproduction uses `--baseline` and
an actual preceding executable. This fixture requires user and mount
namespaces, tmpfs, KVM, and at least 3 GiB available host RAM. It does not change
the node's default isolation mode.

Application private-disk formatting still uses a synchronous external wait.
Its formatter ownership and timeout need a separate live interruption check
before closing the remaining resource and recovery gates. Image preparations
already have the separately qualified [whole-worker lifetime guard](builder-pipeline.md).
Artifact upload and cache writers retain their own quota and physical-space
checks; they are outside this owner-reservation sum. Their interaction with
pending disk promises also remains to be qualified.

## Recorded acceptance

The baseline at `/tmp/cell-admission-baseline-scoped/report.json` reproduces
the overlap on the actual preceding fault executable,
`/tmp/cell-pipeline-guard-final-fault`, SHA-256
`afe1702765f7a75969e2287db80ca280dd441d4749d5432753cc5cf804e633b4`.
Its supervisor snapshot proves that application preparation began before the
large private disk was allocated. All six recorded identities ended, and the
owned namespace fixture was removed.

The final corrected build passes these suites. Reports are at
`/tmp/cell-admission-final-NAME/report.json`.

| NAME          | Checks | Recorded identities |
| ------------- | -----: | ------------------: |
| `qualified`   |     12 |                  30 |
| `concurrency` |      8 |                  35 |
| `restart`     |     23 |                  36 |
| `jobs`        |     15 |                  29 |
| `volumes`     |     11 |                  10 |
| `inputs`      |     31 |                 151 |

The combined provenance audit passes 100 checks and confirms that all 291
recorded identities ended. Every report has no retained state directory or
cleanup error. The admission, concurrency, and input suites use the extended
process observer. The restart, job, and volume suites use their existing
ledgers, which do not record every guard or fast formatter. The counts above
describe recorded identities rather than a complete enumeration of kernel
processes.

The stopped-copy regression separately passes 11 checks at
`/tmp/cell-admission-final-copy/report.json`, bringing acceptance to 111 checks.
Its driver reports fixture removal and actual lifecycle assertions but does
not provide the same process ledger. The admission audit binds that report
to the executable, probe, driver, and supporting copy program without claiming
that the missing ledger exists.

```sh
uv run --no-project scripts/audit_builder_admission.py \
    --manifest /tmp/cell-admission-final-manifest.json \
    --qualification-dir /tmp/cell-admission-final-qualified \
    --baseline-dir /tmp/cell-admission-baseline-scoped \
    --baseline-cell /tmp/cell-pipeline-guard-final-fault \
    --copy-dir /tmp/cell-admission-final-copy \
    --output /tmp/cell-admission-final-audit.json
uv run --no-project scripts/audit_scaling_reports.py \
    --manifest /tmp/cell-admission-final-manifest.json \
    --output /tmp/cell-admission-final-process-audit.json
```

The admission-specific audit checks the disk overlap, the baseline's actual
supervisor, distinct fixture namespaces, queued-attempt identity through
capacity release, unknown-builder retention, unavailable-ownership behavior,
and the separate stopped-copy provenance. Original driver and observer files
remain in the report directories. Earlier exploratory runs are excluded from
the final manifest.

All 211 workspace Rust tests pass, including the new shared-boundary and
overflow checks. Clippy with warnings denied, Rust formatting, Python syntax,
whitespace, and all 24 protocol-table checks pass. The normal executable is
restored at `target/debug/cell`. Controller schema 21, worker journal 8, builder
bundle 7, and preparation recipe `ext4-7` are unchanged. Rust remains the host
toolchain.

| Artifact                                                  | SHA-256                                                            |
| --------------------------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-admission-final-normal`                        | `bc1e15e692d54cc1feb57def8ad59d4f39c07abe2b8af82577f8bfae9d2425f2` |
| `/tmp/cell-admission-final-fault`                         | `0069e60fb1b5eb2ddeb5d0972870a1298967c73049a696ecd2a37fcdbcbab42b` |
| `/var/tmp/cell-metadata-policy-final-guests/builder.json` | `e7a5b3c2e9fe319b83b547c9fb29adacd46f1b29a80c935d02adcb17abd11459` |
