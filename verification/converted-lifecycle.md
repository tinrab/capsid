# Converted-image lifecycle verification

The original lifecycle suites now pass against a real OCI-converted
application. [`test_image_lifecycle.py`](../scripts/test_image_lifecycle.py)
builds the long-running OCI fixture and imports it through the public CLI.
It waits for builder cleanup, then copies the immutable converted artifacts
for the existing regression inputs. Every copied size and checksum must match
the actual prepared manifest. No application filesystem is mounted on the host.

The converted manifest stays unchanged. Its default readiness is `null`.
The CLI and fault suites explicitly request `--readiness-file /ready`, matching
their fixture's behavior. The low-level guest suite uses its existing fixture
launch probe. This preserves the distinction between an image and application
readiness configuration.

## Passing checks

| Stage                       | Checks | Coverage                                                                                                                                                                     |
| --------------------------- | -----: | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Public conversion           |      1 | Actual OCI import, completed builder cleanup, and checksum-identical regression artifacts                                                                                    |
| Original guest suite        |     13 | Readiness, exec results, lost responses, private overlays, orphan reaping, logs, malformed frames, graceful and forced stop, launch failure, and immutable artifacts         |
| Original CLI suite          |     17 | API permissions, lifecycle commands, disconnected log followers, creation and exec deduplication, worker restart, unknown VMM outcomes, cleanup, and application exit status |
| Original worker fault suite |      9 | Three launch crash boundaries, two removal crash boundaries, unresponsive-agent termination, full private storage, log flooding, and ten create/stop/remove cycles           |

All 40 checks pass. The existing report auditor confirms 85 unique recorded
process identities, all ended, with no retained node state or cleanup errors.
The guest driver records actual VMM identities. The CLI and fault drivers
use `NodeObserver` and fail if a recorded process remains live.

## Retained evidence

`.artifacts/lifecycle-ready/reports/report.json` contains the conversion
receipt, source archive hash, exact prepared manifest, readiness configuration,
all check names, and observed process identities. Its `guest`, `cli`, and
`faults` subdirectories retain the original suite reports, logs, and exact
drivers. `setup/prepared.json` is the unchanged manifest exported from the
conversion. The parent checks every child against that manifest's hash,
expected check count, executable where applicable, and current driver.

`audit-manifest.json` and `audit.json` bind the parent report to its driver,
normal and fault executables, observer, guest manifest, and prepared metadata.
The normal executable SHA-256 is
`3de245c6d93ab602c6f2b73b20f2df1f236836d1c3b5d7d9c27848d9d94d5452`.
The fault executable SHA-256 is
`9335f5d7c588c0b3a69d94275028e4e581df051c290904ec39eea58f28a16eab`.
The normal executable and guest bundle come from the retained
[native archive](native-release-refresh.md). Runtime sources and persistent
versions are unchanged.

The first attempt exposed the old tests' implicit fixture readiness
assumption. The application was running, but no probe was configured.
Those failed reports remain in `failed-readiness`, outside the passing count;
all their recorded processes ended and their owned state was removed.
The corrected run adds an explicit probe through the CLI and passes.

Python lint and formatting, Rust formatting, and diff whitespace checks pass.
The duplicate package extraction and fault executable copy are removed after
verification to save space. The parent driver removes its converted disks
only after all suites pass and recorded processes have ended.

## Reproduce

Use the [README command](../docs/development.md#verify-real-image-compatibility) with an
extracted native archive and an explicit fault build. Each report directory
must be new. The driver preserves the full failed state on failure and returns
a nonzero exit status. These results are diagnostic KVM execution and do not
qualify containment, every image-preparation interruption boundary, predecessor
upgrades, or separate-machine installation.
