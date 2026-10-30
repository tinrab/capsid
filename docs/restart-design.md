# Durable instance restart

Restart policy belongs to the immutable instance launch specification. Both
ordinary runs and declarative services use the same controller reconciler. The
guest and independent VM supervisor do not restart applications themselves.

## Policy and operator intent

`never` remains the default. `on-failure` retries confirmed nonzero exits,
signals, and startup failures. A successful exit finishes the policy. An unknown
outcome blocks it. `unless-stopped` permits another attempt after any terminal
outcome, including uncertainty, once the previous execution is fenced.

The worker's observed stopped state also follows natural exits. It cannot
represent manual suppression of restart. A separate persisted control state
distinguishes watching, backoff, explicit suspension, completion, and blocking.
The ordinary stop transaction sets suspension even if the application has
already exited. Explicit start clears suspension and backoff. An old mutation
retry returns its original operation before changing any current intent.
Policy-child operations retain a distinct source so replaying an internal stop
cannot be mistaken for a newly requested manual suspension.

Declarative removal commits child stop intent together with declaration
deletion, as well as cancelling a pending run. This prevents the generic restart
reconciler from racing removal even when workload teardown is paused.

Automatic removal and automatic restart have conflicting lifecycle ownership.
The CLI and API reject their combination before acquisition.

## Retry transaction and clock

A retry plan retains the previous attempt, trigger observation, fixed stop and
start request IDs, selected delay, and deadline. Backoff starts at one second,
doubles, and caps at 60 seconds. Sixty seconds of observed continuous running
reset its consecutive count; the lifetime automatic-start count remains.

The deadline uses Linux `CLOCK_BOOTTIME` plus the host boot identity. It includes
suspend and is independent of wall-clock adjustment. Controller recovery in the
same boot reuses the deadline. Recovery in another boot rebases its recorded
delay once onto that boot's clock, then persists the new deadline.

The worker refreshes execution observations before policy reconciliation. A
persisted running record from before controller loss cannot reset backoff when
the supervisor's current observation establishes an unknown outcome.

The start transaction rechecks the plan, original attempt, unsuspended control,
policy, deadline, and removal state. It archives the prior outcome, creates one
new attempt and operation, and advances the retry counter atomically. A crash
after this commit resumes that new attempt rather than allocating another one.

## Fencing and retained state

Known application exit is not proof that Firecracker has terminated. Automatic
start waits for the existing worker journal's termination proof and for any
management operation using the instance. Supervisor, VMM, disk-group, named
volume, and resource admission rules remain the same as for explicit start.
Due retries wait on one persisted plan during capacity pressure. A shared
reservation snapshot is charged as each start commits, preventing over-admission
without repeatedly decoding the entire instance catalog for each waiting retry.

For an unknown live execution, `unless-stopped` persists an internal stop request
without marking the policy manually suspended. The worker quiesces the owned
execution and confirms termination. If quiescence turns the observation into
stopped-with-unknown-result, the original uncertainty is retained in attempt
history. A subsequently discovered actual exit result takes precedence.

Missing data never silently becomes an empty replacement filesystem. There is
one distinct initial case: an admission failure occurs before allocation. With
no preceding storage-owning attempt, it proves that no writable disk has ever
been created. Retrying that admission can allocate the first disk. Every retry
after an allocated execution must reuse its retained disk.

The prepared image and named-volume identities remain pinned. Automatic restart
does not resolve a tag or reacquire a different image. Startup failures and
temporary capacity shortages use the same admission path; retained-resource
validation failures become inspectable blocked policy state.

Attempt history, execution files, and internal policy operations now have
[bounded retention](retention.md). Collection follows worker observation and
precedes retry admission. A blocked collector prevents further history growth;
operator receipts remain independent of attempt expiry. Node-wide quotas for
operator receipts and retained instances remain separate work.

## Enrolled workers

The leading controller runs the same reconciler for instances on enrolled
workers. Only the evidence and admission differ.

Termination proof comes from the worker that ran the attempt. Its reported
ownership record must name the attempt with cleanup no longer pending. The
worker sends that record only after its supervisor confirms the VM ended and
released its resources. The start transaction checks the proof again, so an
automatic start can never overlap the previous execution. An unknown live
execution under `unless-stopped` gets the same internal stop as locally; the
worker quiesces it and reports the proof.

A remote retry runs on the instance's own worker, which keeps its retained disk.
That worker must be available, not draining or failed, and must have room in
the same placement check that admits job retries. Until then the plan waits
with the reason recorded and allocates nothing. An unreachable worker never
proves termination, so its instances wait. A cluster service can opt into
moving elsewhere with `failover = "replace_unreachable"`; restart never moves
an instance itself.

The plan's deadline uses the deciding controller's boot clock. After a leader
change, the new leader's boot identity differs, so it rebases the recorded delay
once onto its own clock, as a controller does after a host reboot. A plan
therefore restarts at most one delay later than planned, never earlier, and
never twice: the start transaction compares the persisted plan and attempt.
