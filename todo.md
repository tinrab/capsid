# Completed milestone: one useful local parent/child workflow

Run an OCI analysis job in a child VM, publish a JSON result to a shared
workspace, and let a running parent validate it. Retain the result after child
removal, then run another child without overlapping writer ownership.

Finish this workflow with the existing CLI, job groups, workspace service, and
outbound worker connections. Work through the priorities below in order. Keep
packaging, distribution, and separate documentation work outside this milestone.

## Keep development within this machine's budget

Measured on 2026-10-27 with `lscpu`, `free -h`, `df -h`, and `/dev/kvm` inspection:

- Intel Core Ultra 7 255HX with 20 logical CPUs and usable KVM.
- About 31 GiB of RAM, with 24 GiB available during inspection.
- About 28 GiB free on the filesystem shared by the checkout, `/var/tmp`, and
  `/nix/store`. Existing `.artifacts` and `target` directories occupy about
  20 GiB and 26 GiB respectively.

Disk space is the immediate constraint. Use these conservative limits for this
milestone, and recheck available resources before each build or native run.

| Resource | Development limit |
| --- | --- |
| Live VMMs | Three total, including builders, helpers, and stopping VMs |
| Normal topology | One storage VM, one parent, one child |
| Guest CPU | One vCPU per VM |
| Guest memory | Start with 512 MiB for storage and 256 MiB per client; at most 3 GiB configured total |
| Observed process memory | At most 8 GiB attributable RSS across the complete test setup |
| Workspace backing volume | Reuse the 128 MiB fixture and small workspace quotas |
| Disk headroom | Start with at least 23 GiB free; stop admitting new work below 20 GiB |
| Build parallelism | Four Cargo jobs; do not overlap large builds with VM suites |
| Additional retained artifacts | At most 4 GiB for the next candidate, subject to the disk floor |

Two simulated workers still share this machine's limits. Prepare images before
starting the three application VMs. Reserve a slot if image preparation or file
management needs another VM. Count each VMM until its process is confirmed dead.

Reuse matching assets and keep compact reports. After a run ends, remove only
its owned disposable scratch, with process death confirmed first. Preserve the
existing evidence and unrelated files. Do not clear the Nix store to fit a run.

## Start from the verified recovery work

The current implementation already provides workspace creation, quotas,
authenticated grants, fencing, dynamic mounts, required startup mounts,
retention, and explicit deletion. These capabilities do not need another design
or backend before the local workflow is useful.

The retained [recovery checkpoint](.artifacts/workspaces/recovery-checkpoint-4.json)
identifies a tested candidate:

- The [local workflow](.artifacts/workspaces/recovery-local-9/report.json) passes
  21 checks with three VMs and clean teardown. It covers lost replies, controller
  recovery, helper and data-session failures, storage restarts, quotas, atomic
  publication, and 20 attachment cycles.
- The [guest-mount fixture](.artifacts/workspaces/recovery-mounts-2/report.json)
  passes six checks, including stale generations and descriptor cleanup. Its
  fixed routes have a narrower scope than the CLI workflow.
- The [controlled interruption](.artifacts/workspaces/recovery-interrupt-1/qualification.json)
  confirms cleanup of two live outbound guests before namespace teardown. The
  interrupted driver fails intentionally; this is teardown evidence.

These reports qualify their recorded inputs. Later working-tree changes need
fresh evidence. Check off new steps only after their native checks and teardown pass.

## 1. Finish the outbound writer-control failure case

The [outbound workflow](.artifacts/workspaces/recovery-outbound-5/report.json)
passes 29 checks with three VMs, 1 GiB of configured guest memory, and all
52 recorded processes dead. Its [checkpoint](.artifacts/workspaces/outbound-checkpoint-1.json)
records the tested inputs. Control loss preserves data, storage fences the old
writer, and reconnection waits for the relay to acknowledge its routes.

- [x] Complete the partition helper and the resource observer integration. Ensure cleanup closes the observer even when network teardown fails.
- [x] Use one remote storage VM, one remote writer, and one local parent reader. Keep the complete setup within three live VMMs.
- [x] Start a bounded writer before the fault. Block new writer-worker connections to the controller while preserving the established workspace data stream.
- [x] Confirm the worker becomes offline while the parent still observes new file generations. Record the exact traffic cut and packet counters.
- [x] Reject a replacement writer while the old grant remains active. Revoke the old grant and require storage-confirmed fencing before admitting the replacement.
- [x] Restore connectivity. Reject the old grant, clean up the old mount, and recover with a fresh grant without changing surviving VM attempts.
- [x] Pass the full outbound workspace workflow with complete resource accounting and clean teardown.

Heartbeat requests and workspace data use separate TCP connections to the same
controller endpoint. A blanket port block cuts both and cannot establish this
case. Worker unavailability alone does not prove that its writer has stopped.

Completion requires evidence of continued data access during control loss and
safe replacement after fencing. A namespace test remains a single-host test.

## 2. Run a real job that publishes a useful result

Use a small, fixed source fixture and tools already available in the prepared
OCI application where possible. A file and line-count analysis is sufficient.
Keep input and output small enough to validate exactly.

- [x] Run the analysis through the normal OCI job and job-group paths. Declare its writable workspace before launch and write output on the first execution.
- [x] Publish a JSON result containing the input identity, file count, line count, and job outcome. Retain bounded application logs with the result.
- [x] Keep the parent running with a read-only mount. Have it validate the JSON and expected values while the child is still alive.
- [x] Publish complete files with flush and rename. For several output files, publish a manifest last and validate the referenced generation.
- [x] Use an explicit completion acknowledgement to coordinate the child and parent. Do not insert an application sleep to conceal a startup race.
- [x] Remove the child and read the result again. After fencing its writer, run a replacement child and validate its new publication.
- [x] Confirm that the parent cannot read the child's private files. Retain results until explicit workspace deletion.

Completion means a repeatable job that produces validated output, uses the
existing APIs, and leaves no VM or mount resources behind. Fix concrete CLI or
lifecycle friction found here before adding another orchestration layer.

## 3. Prove queued jobs reuse one child slot

Keep storage and parent running. Queue three small jobs with group concurrency
one, using small result workspaces. Run them sequentially through the remaining
VM slot.

- [x] Remove each completed job's VM resources before starting the next. Verify physical process death and preserve its result workspace.
- [x] Record that live VMM count never exceeds three, including during cleanup and replacement.
- [x] Occupy the child worker's capacity, then retry a completed or failed member assigned to that worker. Keep the retry queued without consuming an application attempt on admission failure.
- [x] Release the occupied capacity and verify that the retry starts once, completes, and releases its resources.
- [x] Record scheduling reasons, attempt identities, and retained results through the CLI. Keep group admission and worker CPU and memory admission distinct.

The outbound workflow now includes the bounded three-job case and an admitted
retry blocked by actual worker CPU capacity. Four publications analyse three
repository files, totalling 61 lines and 1,198 bytes. The original job-group
driver still defaults to four concurrent VMs and a 40-job batch. Those larger
cases remain excluded by the local budget, as recorded in the checkpoint.

## 4. Keep control operations responsive during file traffic

The [local recovery workflow](.artifacts/workspaces/recovery-local-10/report.json)
passes 22 checks, including a bounded producer and concurrent reader. Inspect,
detach, revoke, and termination-confirmed stop all finish within the declared
30-second deadline. All 39 recorded processes are dead.

- [x] Exercise inspect, stop, detach, and revoke while filesystem traffic is active. Require completion within declared driver deadlines and record timings.
- [x] Verify failed I/O stays an error until cleanup. Keep the mount target from becoming a writable ordinary directory after connection or helper loss.
- [x] Confirm fencing and cleanup work under quota pressure without blocking unrelated workspace operations.

The recorded 20-cycle attachment check already has stable live session and
descriptor counts. Repeat it if changes affect those paths. Increase the cycle
count only to investigate a specific leak, and account separately for retained
receipts and live resources.

## 5. Verify one final candidate

The [final summary](.artifacts/workspaces/final-summary.json) and
[checkpoint](.artifacts/workspaces/recovery-checkpoint-6.json) record 93 positive
native checks and one controlled SIGINT qualification. The final regressions
pass 17 lifecycle, 11 volume, and eight worker-intent checks. All recorded
processes are dead, and the source, asset, and driver hashes identify the tested
candidate. Larger tests and future capabilities remain explicitly excluded.

- [x] Run formatting, strict linting, and complete source verification after implementation changes settle. See `.artifacts/workspaces/final-source-1.log`, `.artifacts/workspaces/final-lint-1.log`, and `.artifacts/workspaces/final-format-1.log`.
- [x] Pass the local workflow with recovery cases and the completed outbound workspace workflow using matching host and guest assets. See `recovery-local-10` and `recovery-outbound-5`.
- [x] Run the affected guest-mount, bounded job-group, volume, lifecycle, and worker-intent checks sequentially. Identify any case that cannot fit the budget rather than silently skipping it.
- [x] Retain one compact summary with source and asset hashes, topology, configured memory, observed RSS, peak VMM count, minimum disk headroom, timings, and excluded cases.
- [x] Confirm all owned processes are dead and all owned namespaces are gone before deleting disposable scratch. Include observer and teardown results in the final outcome.

A functional pass with observer errors, unexplained surviving processes, or
forced cleanup remains a failed run. Inspect a failed operation and its original
state before starting another attempt.

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) and use the
[justfile](justfile) recipes. Run host Rust inside `nix develop` and Python tools
through `uv`.

```sh
CARGO_BUILD_JOBS=4 nix develop --command just format-check
CARGO_BUILD_JOBS=4 nix develop --command just lint
CARGO_BUILD_JOBS=4 RUST_TEST_THREADS=4 nix develop --command just verify
```

For native checks, inspect the relevant recipe and driver arguments first. Use
an explicitly selected executable, matching prepared assets, and a fresh report
directory. The relevant recipes include `test-workspace-workflow` with
`--fault-cases`, `test-workspace-mounts`, `test-outbound` with
`--workspace-workflow`, `test-job-groups`, and `test-worker-intent`. Check their
VM counts before launching broader qualification recipes.

## Revisit after this workflow works

Use the broader direction in [docs/idea.md](docs/idea.md) and [plan.md](plan.md)
when a real local workload exposes the next limitation.

Defer libp2p, new transports, public reverse tunnels, autoscaling, snapshots,
alternative runtimes, replicated storage, and independent-host availability.
Keep the existing outbound transport while completing this milestone.

Also defer six-VM tests, 32 simultaneous mounts or reader VMs, 1,000-cycle soaks,
and throughput benchmarks. This machine can support useful development without
making those targets routine. Reconsider them when a specific workload needs
them and storage headroom permits the experiment.
