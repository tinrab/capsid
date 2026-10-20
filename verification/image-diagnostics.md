# Image failure diagnostics acceptance

Image preparation and registry acquisition now retain `state.category`
alongside `state.reason`. Categories come from typed errors and authoritative
I/O kinds. A message's wording does not determine its category. The
[diagnostic contract](../docs/images.md#failure-diagnostics) defines the categories
and request-retry behavior.

Instance startup remains separate. The CLI reports the startup stage from the
failed operation's original attempt. Ordinary nonzero application exits keep
their actual status and recorded outcome.

## Recorded builds

| Artifact                                                          | SHA-256                                                            |
| ----------------------------------------------------------------- | ------------------------------------------------------------------ |
| `/tmp/cell-diagnostics-qualified-normal`                          | `aa72e7d4f4c32a456c8186623be3f8677075eefbf89af135b0ac46bd321fdea7` |
| `/tmp/cell-diagnostics-qualified-fault`                           | `0f4693769e7fac3c64fe2b859b5f68da78d65c925bd9714286728ba38f09c2e6` |
| `/var/tmp/cell-diagnostics-qualified-guests/builder/builder.json` | `5d9548ae71289a010e08a138e9174990370f8a6c4e2814ad5b352bfc88c9dbf1` |

The builder bundle includes the new guest failure producer and its checked
kernel and application runtime. The older bundle is
`/var/tmp/cell-readiness-checked-guests/builder/builder.json`, SHA-256
`c13abaf0ec7c212b8cc44fc750a1c063751e78581496a6dc9e3612694367a3e6`.

The new failure serial record has schema 1, its builder attempt ID, and a
bounded category and reason. The host accepts it only for the expected schema
and attempt, with a reason of at most 4 KiB and no raw control characters.
It prefers the final matching report. The existing text error marker remains
for older hosts. Successful builder control protocol 2, guest and bundle
versions, materialization recipe, and database schemas remain unchanged.
The builder artifact fingerprint changes with its new executable.

Those results describe the builds in the table above, which use recipe
`ext4-5`. The later [filesystem metadata change](filesystem-metadata.md) bumps
the recipe to `ext4-6`. A new host rejects an older recipe bundle with
`guest_incompatible`; rebuild the bundle before importing images. The current
driver checks this rejection when `--older-assets` declares a different recipe.
Its text-only legacy-failure check still applies to compatible recipe bundles.

## Current checks

| Report directory                                   | Checks | Scope                                                                                                 |
| -------------------------------------------------- | ------ | ----------------------------------------------------------------------------------------------------- |
| `/tmp/cell-image-diagnostics-qualified`            | 13     | Normal host, rebuilt builder, legacy guest and record compatibility, two private node stores          |
| `/tmp/cell-image-diagnostics-qualified-deadline`   | 6      | Actual production deadline, daemon loss, responsiveness, explicit recovery, and application execution |
| `/tmp/cell-image-diagnostics-qualified-inspection` | 12     | Current normal host and guest bundle, unchanged inspection fields and cache observations              |

The diagnostic driver proves:

- Malformed local archive input reports `invalid_input`.
- An ARM64 image reports `guest_incompatible` on the x86-64 backend.
- A validated layer with a missing hard-link target reaches the real unpacker
  and reports `conversion_failed`, retaining the tool's diagnostic.
- Registry HTTP 404 reports `content_unavailable` without starting a builder.
- Unsupported registry image metadata reports `guest_incompatible`.
- A mismatched registry digest reports `invalid_input`.
- An unsupported host-selected guest bundle reports `guest_incompatible`.
- A missing executable reports an application launch failure at its recorded
  application stage.
- A successfully launched application running `exit 23` returns 23 and records
  a stopped application with code 23.
- Removing the category from an owned, stopped node's stored failure simulates
  an older record. Reload preserves its reason and defaults to `unclassified`.
- Replaying that original request keeps its preparation and attempt IDs.
- An older guest's text-only failure remains `unclassified`.
- A completed real builder reaches cache publication, then reports
  `resource_limit` when the node quota rejects it.

The deadline driver freezes an actual builder VMM after resolution and kills
the daemon. Its independent supervisor enforces the production 180-second
deadline. Recovery retains the original failure and request identity; an
explicit fresh request succeeds. The final failure is `deadline_exceeded`,
with termination-confirmed resource cleanup. Lifecycle requests and exec
remain responsive while the VMM is frozen.

The inspection regression checks referenced cache accounting, metadata read
bounds, missing and symlinked artifacts, oversized metadata, registry aliases,
controller restart, failed-source inspection, and history after eviction.

## Audit and cleanup evidence

The diagnostic and inspection reports retain full ledgers of 32 distinct
controllers, supervisors, and VMMs. All ended, both reports have null retained
state roots, and neither has a cleanup or observer error. The deadline report
retains its original supervisor and VMM identities but has no full flat
process ledger. The audit separately confirms both original processes ended.
It also checks the failure category, timing, original and fresh operation
identities, current driver and executable hashes, and exact guest metadata.

```sh
uv run --no-project scripts/audit_image_diagnostics.py \
	--manifest /tmp/cell-image-diagnostics-current-manifest.json \
	--deadline-report /tmp/cell-image-diagnostics-qualified-deadline \
	--deadline-cell /tmp/cell-diagnostics-qualified-fault \
	--deadline-assets /var/tmp/cell-diagnostics-qualified-guests/builder/builder.json \
	--output /tmp/cell-image-diagnostics-current-audit.json
```

The combined result covers 31 completed checks. Workspace tests passed all
200 cases, including typed I/O wrappers, bounded diagnostics, malformed tar
parsing, and preservation of operating-system read errors. Warning-denied
Clippy and formatting passed. Logs are
`/tmp/cell-diagnostics-qualified-rust-tests.log`,
`/tmp/cell-diagnostics-qualified-clippy.log`, and
`/tmp/cell-diagnostics-qualified-normal-build.log`.

## Reproduce

Use host Rust and the development environment's pinned guest tools. Choose
new output and report directories:

```sh
cargo build -p cell-cli --locked -j2
uv run --no-project scripts/build_builder.py \
	--output /var/tmp/cell-diagnostic-guests-new
uv run --no-project scripts/test_image_diagnostics.py \
	--cell target/debug/cell \
	--assets /var/tmp/cell-diagnostic-guests-new/builder.json \
	--older-assets /var/tmp/cell-readiness-checked-guests/builder/builder.json \
	--diagnostic-unjailed --report-dir /tmp/cell-diagnostics-new
CARGO_TARGET_DIR=target/faults \
	cargo build -p cell-cli --features fault-injection --locked -j2
uv run --no-project scripts/test_builder_timeout.py \
	--cell target/faults/debug/cell \
	--assets /var/tmp/cell-diagnostic-guests-new/builder.json \
	--prepared /var/tmp/cell-readiness-checked-guests/fixture/prepared.json \
	--diagnostic-unjailed --report-dir /tmp/cell-diagnostic-deadline-new
```

The deadline test takes roughly three minutes. It uses an owned stopped VMM;
it does not reduce the production deadline. Every node store and registry
fixture belongs to the test. Failed runs retain their state and original
reports. The earlier malformed-archive run exposed the tar reader's generic
I/O error; parsing now classifies that error at the archive-read boundary.
Filesystem and write errors keep their I/O provenance. An earlier launch test
exposed the operation-polling path, which now obtains its stage from the
pinned attempt.

These checks use explicit diagnostic execution. The deferred jailed-system
qualification is outside their scope.
