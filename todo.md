# Local job groups qualified

Qualify durable groups of independent jobs on two outbound-only workers using
real KVM. The acceptance target is 40 jobs with at most four application VMs
alive at once, including attempts that are starting, stopping, or uncertain.

Each member remains an ordinary Cell job with its own retry policy, private
files, attempts, and retained result. The group owns the queue, concurrency
limit, cancellation, and removal.

## Current status

The [combined qualification](.artifacts/job-groups/qualification-4/report.json)
passed with fresh executables and guest assets built from frozen source. The
[requirement audit](.artifacts/job-groups/qualification-4/audit.json) maps all
38 checklist items to source tests, reviewed guards, and runtime evidence.

The later [review fixes](.artifacts/review-fixes/report.json) cover forwarding
lifetimes, retained v1 deliveries, retry capacity, and the worker-intent driver.
Full source checks and targeted real-VM regressions passed for those changes.
The combined qualification above applies to its recorded candidate.

All 40 jobs completed once with the expected outputs on both outbound-only
workers. The observer recorded a peak of four application VMs. Controller and
worker restarts, partitions, cancellation, retries, retained-file retrieval,
competing groups, repeated batches, and receipt limits passed. All 14 group
checks ran without skips.

Formatting, strict linting, the complete source tier, eight networking suites,
standalone jobs, scaling, and node drain passed. The injected driver failure
reached the expected exception with four live VMs and 36 queued jobs. Both
group runs cleaned up without observer errors, cleanup errors, or forced kills.
The audit confirmed that all 243 recorded cleanup process identities had ended.

The debug host build completed the 40-job batch in 185.55 seconds, about
0.216 jobs per second including queueing and output validation. Startup latency
was sampled for 35 attempts, with five missing observations. Detailed queue
latencies, resource samples from three batches, and retained-record counts are
in the audit. This is local diagnostic evidence from one Linux kernel.

## 1. Verify cancellation and result retention

- [x] Trace the failed member from the pre-cancellation snapshot through slot reservation, instance creation, cancellation acceptance, and termination.
- [x] Determine whether launch crossed accepted cancellation or occurred between the earlier snapshot and acceptance. Preserve the raw evidence before changing the test or runtime.
- [x] Fix the cause and add a focused regression. Prove that cancellation prevents new admission after acceptance and terminates work admitted earlier.
- [x] Keep completed results and private files available until explicit removal.
- [x] Rerun the recovery and cancellation case with real VMs, then run the complete group suite on the corrected candidate.

## 2. Audit persistence and admission

- [x] Check every launch path, including direct starts, automatic retries, explicit reruns, and recovery. Enforce group ownership before launch side effects.
- [x] Prove that concurrent submissions and dispatch cannot duplicate membership or exceed the concurrency limit.
- [x] Reject conflicting request reuse, excess members, and exhausted metadata quotas atomically.
- [x] Bound retained runs and mutation receipts. Keep cancellation and removal possible when ordinary history reaches its limit.
- [x] Release a slot only after confirmed termination or proof that launch never occurred. Reject stale observations after the run, attempt, or reservation changes.
- [x] Preserve retry backoff and attempt budgets. Require another reservation before retry, and never automatically replace an uncertain attempt.
- [x] Preserve resource admission, placement, node drain, private-network permissions, and volume ownership. Queued jobs reserve no application VM memory.
- [x] Expose blocked-progress reasons and member job, run, instance, attempt, and worker identities in inspection.

Use focused store and lifecycle tests for transaction rollback, concurrency,
stale observations, and quota limits. Use real VMs to verify execution ownership.

## 3. Complete recovery and cancellation coverage

- [x] Restart the controller with active and queued work. Preserve identities, queue order, reservations, and live attempts.
- [x] Restart a worker daemon while its VMs survive. Recover the original attempts without extra slots.
- [x] Partition a worker with live VMs. Retain uncertain attempts and their slots while eligible work progresses on the healthy worker.
- [x] Reconnect the worker and reconcile its original attempts. Reject delayed replies and stale observations.
- [x] Lose replies after create, submit, dispatch, cancel, and remove. Replay the original request identities without extra members or attempts.
- [x] Exercise known failure, timeout, explicit rerun, and unknown outcome through the CLI and API.
- [x] Race cancellation against submission, reservation, launch, completion, and retry. Prove that queued work cannot start after accepted cancellation.
- [x] Restart the controller after cancellation. Preserve cancellation intent and keep unreachable live VMs pending until termination is confirmed.
- [x] Retrieve finished results and private files after cancellation and after execution slots are released.
- [x] Refuse removal while execution or owned cleanup remains unresolved. Respect volume references during cleanup.
- [x] Remove a group and reuse its name. Keep old receipts bound to the original group.
- [x] Run competing groups alongside ungrouped work. Verify bounded dispatch and progress as capacity becomes available.
- [x] Verify existing management authorization. Group membership must grant guests no additional access to other members or the controller.

Request replay preserves accepted identities. It cannot guarantee exactly-once
application side effects.

## 4. Qualify one final candidate

- [x] Run formatting, linting, and the complete source checks after the implementation stabilizes.
- [x] Build a fresh executable and matching guest assets. Use pinned OCI input, disposable state, and a new report directory.
- [x] Submit 40 distinguishable jobs with concurrency four. Observe four active VMs and 36 queued jobs, with both outbound-only workers participating.
- [x] Correlate reservations and attempts with actual VMM process identities throughout execution. Validate all 40 results and outputs.
- [x] Validate management-VM classification against worker ownership records. Fail on unexplained live VMs, and preserve raw observations on failure.
- [x] Run repeated batches. Check memory, descriptors, metadata growth, and leftover processes. Compare resource samples only for the same process identity.
- [x] Record queue wait, VM startup latency, completion throughput, and controller and worker resource use. Record missing samples explicitly.
- [x] Pass standalone-job, service-scaling, node-drain, private-network, and outbound-attachment regressions on the same candidate.
- [x] Inject a driver failure with active and queued work. Verify cleanup before namespace teardown. Treat forced cleanup as a failure.
- [x] Record source, executable, guest asset, OCI input, driver, observer, and topology identities. Report skips separately from passes.
- [x] Keep source unchanged during qualification. Require no observer errors, cleanup errors, unexplained processes, or forced kills for a passing run.
- [x] Audit every requirement above against source tests and runtime reports before marking this milestone complete.

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and use the
[justfile](justfile) recipes. Run host Rust inside `nix develop` and Python
through `uv`.

```sh
nix develop --command just format
nix develop --command just lint
nix develop --command just verify
nix develop --command just test-job-groups --help
nix develop --command just qualify-job-groups <new-report-dir> <postgres-oci-layout>
```

Completion requires one final candidate to pass the 40-job workflow, recovery,
cancellation, replay, retention, cleanup, and affected regressions. Describe the
evidence as local diagnostic testing on one Linux kernel.

Keep this milestone focused on local development. The broader roadmap remains
in [plan.md](plan.md). Documentation, packaging, distribution, and physical-host
qualification remain outside this milestone.
