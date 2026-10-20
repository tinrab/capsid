# Preparation resource verification

The combined preparation resource-limits checklist item now has a passing
70-check audit. Reports, driver snapshots, identities, build logs, and the
audit manifest live in `.artifacts/resource-ready`.

| Report                                | Checks | Evidence                                                                                                   |
| ------------------------------------- | -----: | ---------------------------------------------------------------------------------------------------------- |
| `inputs-current`                      |     31 | Encoded and expanded bytes, entry count, output limits, malformed metadata, and a valid conversion control |
| `shared-admission`                    |     15 | Shared application/builder memory and disk promises, restart, unknown ownership, and safe rejection        |
| `deadline-publication`                |      8 | Full preparation deadline with the host worker frozen before publication                                   |
| `deadline-ready`                      |      8 | Same deadline with the worker frozen before publishing operation completion                                |
| Previous `builder-concurrency` report |      8 | Shared conversion, default two-builder limit, configured four-builder limit, and restart adoption          |

The last report is retained at
`.artifacts/preparation-ready/builder-concurrency/report.json`. Its exact fault
executable hash matches this build, so it is reused without rerunning it.
The other 62 checks are fresh results. An initial 31-case input run also
passed before the driver cleanup; it is excluded from the 70-check total.

## Qualified inputs and limits

The normal executable comes from the retained
[native archive](native-release-refresh.md). Its SHA-256 is
`3de245c6d93ab602c6f2b73b20f2df1f236836d1c3b5d7d9c27848d9d94d5452`.
The fault executable SHA-256 is
`9335f5d7c588c0b3a69d94275028e4e581df051c290904ec39eea58f28a16eab`.
The disk-ownership probe SHA-256 is
`70d3efb652eb15098638045635bc138109b6ca04133bce91225be44592d125eb`.
`identities.json`, `release.json`, and `guest-input.json` retain the package
and guest identities. Runtime sources and persistent versions are unchanged.

The input suite verifies the 512 MiB source limit at client and daemon
boundaries, the 1 GiB expanded-stream limit, 100,000-entry limit, bounded JSON
and index nesting, and work/output disk exhaustion. Invalid inputs publish no
application disk and create no application instance. The valid control
converts and runs through the ordinary public workflow.

The [full preparation limits](../docs/images.md#preparation-and-limits) include
256 MiB guest RAM, a 384 MiB builder admission reservation, and 512 MiB work
and maximum output disks. Admission tests run in private user and mount
namespaces with controlled free-space and memory views. They verify promises
in both directions, retained ownership across controller replacement, and
fail-closed behavior for unknown or unreadable owners. These are admission
and functional KVM checks, not host-containment qualification.

## Full deadline and cleanup

The two deadline tests ran concurrently without shortening the production
limit. Both preserve the guard, worker, attempt, and absolute deadline across
controller restart. At expiry the controller is stopped. The guard kills and
reaps both the frozen worker and a descendant in a separate session.

Measured elapsed times are 300.162 seconds before publication and 300.188
seconds before operation completion. Both produce `deadline_exceeded`, retain
the original failure on equivalent retry, and allow a fresh request to
prepare or reuse only committed output and run a real application VM.
Final charged cache usage, reservations, and transfer leases return to zero.

[`audit_builder_pipeline.py`](../scripts/audit_builder_pipeline.py) verifies
both deadline reports and calls the shared report auditor for all five
selected reports. `audit.json` records 70 checks and 259 unique process
identities, all ended. The audit checks executable, driver, observer, probe,
guest-manifest, prepared-fixture, and source-archive hashes where present,
along with cleanup and deadline evidence.

## Driver cleanup and reproduction

Python checks found old import ordering, executable permissions, exception
annotations, loop binding, and formatting issues. The pipeline and admission
changes preserve their complete executable syntax trees.
`driver-equivalence.json` records their original and current hashes and that
comparison. Their reports pin the original driver snapshots. The input suite
was rerun after explicitly binding its loop variable and passes all 31 cases
with the current driver. All three scripts now pass Ruff lint and formatting.
Rust formatting and diff whitespace checks also pass.

Reproduce the deadline pair with the commands in
[pipeline verification](builder-pipeline.md). Use the host Rust toolchain to
build the fault CLI and `disk_lease` example, and select the guest manifest
from an extracted native archive. Input and admission reproduction commands
are in [the README](../docs/development.md#verify-image-preparation) and
[shared admission](builder-admission.md). Restore the normal CLI afterward
with `cargo build -p cell-cli --locked`.

The duplicate package extraction and fault executable copy are removed after
verification to save space. Recreating those inputs is necessary to rerun the
retained audit manifest. This qualification does not repeat the deleted
historical baseline reproduction, every preparation interruption boundary,
complete phase-release acceptance, or separate-machine installation.
