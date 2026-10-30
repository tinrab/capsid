# Automatic instance removal

`cell run --rm` makes cleanup a persisted instance policy. The controller removes
only instance-owned data after termination is confirmed. Image cache entries and
named volumes keep their independent lifetimes. Unknown executions remain
retained until an operator explicitly stops or removes them.

## Alternatives

| Sketch                                                                | Failure behavior                                                                | Decision  |
| --------------------------------------------------------------------- | ------------------------------------------------------------------------------- | --------- |
| CLI waits, then requests removal                                      | A dead CLI leaves data behind; detached commands cannot clean themselves        | Reject    |
| Worker immediately removes terminal instances                         | A fast job can lose output before its CLI first reads logs                      | Reject    |
| Worker saves a bounded completion receipt, then uses existing removal | Restart resumes cleanup; attached and detached retries retain the actual result | Implement |

The receipt transaction captures terminal metadata and log tails before it
requests removal. It uses immutable instance and attempt IDs. Cleanup reuses
the existing termination proofs, disk tombstone, attempt collection, and volume
reference release. There is no grace timer or client acknowledgement needed
for removal. Client disconnect does not cancel a running application.

## Data and retention

The original run input and resolved instance specification include an immutable
`auto_remove` boolean, default false for older requests and instances. Retrying
a request cannot change that policy. Such instances cannot be explicitly
started again; a new execution requires a new creation request.

The instance tombstone retains the final observed attempt, application-log end,
and serial-log end. A bounded SQLite table keeps raw application and serial
tails for the latest 128 automatic completions, at most 64 KiB per stream.
This bounds retained raw log content to 16 MiB plus SQLite overhead. It does not
retain disks or attempt directories. Evicting old tails preserves terminal
metadata and offsets, so clients see truncation and the actual recorded result.
No exit code is invented when the application outcome was unobserved.

Known terminal observations are immutable. Recovery can refine an unknown
stopped outcome when an actual exit becomes available, but it cannot erase a
known exit or startup failure with a weaker termination observation. This also
applies when prior-boot journal records prove that processes no longer execute.

The receipt and removal intent commit together. Reconciliation and duplicate
requests cannot overwrite a receipt or repeat application execution. Existing
log and attempt APIs serve it after removal. A following CLI pins the original
instance and attempt, even if the old name is reused while it is paused.

## Acceptance

Exercise fast finite jobs, nonzero exits and signals, detached cleanup, named
volume retention, startup failure, client disconnect, controller loss during
execution and at receipt/deletion boundaries, unknown VM loss, old request
retries after name reuse, downgrade rejection, and bounded receipt eviction.
Keep application output separate from CLI progress and preserve its exit code.
