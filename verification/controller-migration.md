# Controller migration verification

Controller startup validates and replays independent accepted history before
schema migration. Damaged history cannot trigger schema or data migrations on an
existing controller projection. This change prepares the controller for the
metadata that distributed execution needs. It does not dispatch remote workloads.

## Reproduced failure

The previous worker-session package ran migration SQL before opening
`controller.db.authority`. A regression fixture supplies an older projection and
a damaged authority checkpoint. That executable rejects startup but first
changes the projection from schema 24 to 25 and recreates a missing index.

Both a Rust test and the real packaged CLI reproduce this failure. The native
exercise retains a real microVM while startup fails. It restores valid accepted
history in its cleanup path, then stops the VM and removes owned test state.
Failure logs and the frozen driver remain in
`.artifacts/controller-migration-ready/native-baseline`.

The updated native exercise checks that schema 24 and the missing index remain
unchanged after rejection. Restoring accepted history then recovers the same
attempt and its guest data.

## Accepted schema checkpoints

Ordinary mutations remain SQLite changesets. Their checksums use the schema
recorded in the authority journal, so a later executable can validate old history
using its original schema.

A schema upgrade follows this order:

1. Validate accepted history and recover its current projection.
2. Copy that projection to a private staging database and migrate the copy.
3. Check the target schema and preserve the original history cursor.
4. Allocate one later history sequence while preserving the authority epoch.
5. Atomically commit the new schema, head, and complete checkpoint in the
   authority journal. Retire the old changesets in the same transaction.
6. Install that accepted checkpoint into the local projection.

If a process dies before acceptance, its staged migration remains unaccepted.
After acceptance, an older or missing projection recovers from the checkpoint.
An interrupted installation cannot require a new authority or replacement
request IDs. A repeated startup recognizes the accepted schema and skips its
migration. An older executable rejects a newer journal even if the projection
still has the older schema.

The current package keeps controller schema 25 and worker schema 13. Rust tests
exercise a synthetic next schema through the production checkpoint path. Its
probe table exists only in the test fixture. No schema-26 placement data or
distributed execution is shipped by this change.

## Verification scope

The archive is `.artifacts/controller-migration-ready/cell-linux-amd64.tar.gz`,
38,530,170 bytes, with SHA-256
`0cd146d5aa0dc0e23c87187464820575717bb96cf20438834b7401e3dd8ef954`.
Its CLI SHA-256 is
`e3d5f27248eb1e49ceaaf3176f68eac8b3ebcb886395b795da7833971b424ee7`.
The genuine predecessor is the retained worker-session archive, with SHA-256
`132c70e216fcd284e4197da1d00b4855593faf8cfeabafad8159107886e5c2a0`.
Firecracker 1.17.0 and trusted guest artifacts are unchanged.

Rust tests cover replay before migration, stable creation and stop receipts,
continued writes under the new schema, old and missing projection recovery,
failed migration, failed checkpoint acceptance, and failed projection
installation. Actual child processes receive SIGKILL immediately before
acceptance, after acceptance, and after projection installation. Recovery
preserves the authority epoch and advances the migration sequence once.

All 282 workspace tests passed with all features enabled. Clippy passed with
warnings denied. The default development CLI was rebuilt after these checks.
The final portable archive passed 96 native checks:

| Exercise                                   | Checks |
| ------------------------------------------ | -----: |
| Controller recovery and migration ordering |      8 |
| Worker sessions                            |      8 |
| Enrollment and credentials                 |     11 |
| Node identity and SSH selection            |      7 |
| Authority binding                          |      3 |
| Cold restoration and offline inventory     |     17 |
| Installer format compatibility             |     13 |
| Six upgrade interruption points            |     29 |

Both installation releases have the same state versions. The installer therefore
skips its incompatible-format downgrade check for this pair. Its separate
13-check format suite still qualifies incompatible-format refusal.
Worker-session qualification also uses the genuine enrollment package to retain
coverage of worker schema 12 and registry schema 1 migration.

The audit at `.artifacts/controller-migration-ready/audit.py` verifies the archive,
frozen sources and drivers, test reports, and all 147 recorded process identities,
including the expected baseline failure. Every recorded process ended, test
state was removed, and current sources match the qualified snapshot.

The native tests use diagnostic unjailed Firecracker on one Linux kernel.
Independent-kernel worker execution, placement, reservations, artifact transfer,
and proxy routing remain in [the cluster checklist](../plan.md#open-qualification-checklist).
Whole-history rollback still requires the fences and operator reconciliation
described in [backup.md](../docs/backup.md).
