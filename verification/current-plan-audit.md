# Current implementation and open plan gates

This report records the pre-refactor baseline. The cleanup refactor passes
`cargo check --workspace --all-targets --all-features --locked` without warnings.
447 workspace tests passed with 1 native VM test ignored.
Clippy and standalone acceptance drivers have not been run for this revision. Its current
source differs from the retained fingerprints.

The diagnostic implementation covers the initial application, Docker-like CLI,
local orchestration, SSH control, small-cluster execution, and managed secrets.
The complete plan is not qualified for release. The six unchecked entries in
[plan.md](../plan.md#open-qualification-checklist) remain open; future relay and shared-workspace milestones
also remain outside the initial implementation scope.

## Current source verification

A fresh offline Cargo run rebuilt all eight workspace members and their
dependencies with the host Rust 1.99.1 toolchain. It passed 446 tests with one
existing ignored native-VM test, followed by Clippy across all targets and
features with warnings denied. The logs contain 13 unit/integration binaries
and five doctest summaries. Source identities cover 242 Rust, manifest, and
native source files, including the local dependency patches.

Cargo output and package-cache metadata used private RAM storage. Tests used a
second RAM-backed filesystem to preserve the existing cross-filesystem copy
regression. The run used cached dependency sources offline, not cached compiled
workspace libraries. No Nix or portable release build ran. All build and test
scratch was removed.

Reproduce the source run and evidence audit with:

```sh
python3 scripts/check_workspace.py --report-dir /tmp/cell-source-report --offline
python3 scripts/audit_source_report.py --report-dir /tmp/cell-source-report
```

The reports and logs are in `.artifacts/workspace-source/`. The audit checks
current source identities and retained artifact identities. Its passing result
does not mark the overall goal complete.

## Requirement evidence and its limits

| Plan requirement                                                                                                 | Evidence inspected                                                                                                                                                                | Current limit                                                                                                                                 |
| ---------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Run a prepared application, observe readiness, execute, log, stop, and clean up                                  | [Phase-one lifecycle](phase-1.md), current [SSH/KVM workflow](managed-secrets.md#ssh-management-and-remote-launch), fresh workspace tests                                         | Explicit diagnostic runtime; jailed containment is deferred                                                                                   |
| OCI packaging, identity checks, supported images, cache, overrides, and retained lifecycle                       | [Image phase](phase-2.md), [platform selection](platform-selection.md), current [OCI/declarative workflow](managed-secrets.md#declarative-workloads-and-unavailable-keys)         | Earlier portable results retain their own versions; current source has no new qualified archive                                               |
| Named volumes, exclusivity, stop/start retention, and removal ownership                                          | [Disk lifecycle](disks.md), [remote volume qualification](remote-volumes.md), [cold restoration](cold-restore.md), fresh workspace tests                                          | Physical storage and broader cross-host recovery remain unqualified                                                                           |
| Services, jobs, readiness, restart, updates, rollback, and scaling                                               | [Local orchestration](local-orchestration.md), [jobs](jobs.md), [scaling](scaling-qualification.md), current declarative secret workflow                                          | Recorded runtime scope varies by artifact; no general production claim                                                                        |
| SSH contexts, fixed remote helper, client-only operation, host-key refusal, forwarding, and target separation    | [Remote operation](remote.md), [separate-kernel installed workflow](remote-node-vm.md), current [pinned SSH secret workflow](managed-secrets.md#ssh-management-and-remote-launch) | Current source SSH checks use loopback on one Linux host; additional client operating systems remain open                                     |
| Worker enrollment, role-scoped mTLS, command receipts, placement, and proxies                                    | [Enrollment](enrollment.md), [worker intent](worker-intent.md), [cluster placement](cluster-placement.md), [proxy streams](proxy-streams.md), current two-worker secret workflow  | Independent physical-host pilot and its full fault matrix remain open                                                                         |
| Encrypted values, external protected keys, post-ready injection, metadata-only retained records, and key restore | [Managed-secret evidence](managed-secrets.md), current SSH workflow, fresh workspace tests                                                                                        | Source diagnostic feature is implemented; physical backup durability, jailed handoff, and current installed-release qualification remain open |
| Native installation and compatible upgrades                                                                      | Retained quiet-supervisor archive hash matches its [45-check qualification](quiet-supervisor.md); [source key service checks](managed-secrets.md#service-key-configuration)       | The archive remains controller 35/worker 22; current source is 36/23 and needs a new archive and upgrade qualification                        |
| No accumulating resources after 1,000 lifecycle cycles                                                           | `.artifacts/recovery-inventory-ready/endurance/report.json` records all 1,000 cycles and 64 samples; [endurance audit](endurance.md) identifies its exact artifact                | This is retained archive evidence, not a new endurance run against current source                                                             |
| Recovery, backup restoration, replay identity, and ownership fencing                                             | [Controller authority](recovery-authority.md), [installed restore](installed-state-restore.md), [key restoration](managed-secrets.md#encrypted-catalogue-and-key-restoration)     | Unreachable-source uncertainty, arbitrary installed relocation, and physical durability remain open                                           |
| Resource pressure, malformed inputs, network denial, credentials, stale observations, and interrupted lifecycle  | Fresh workspace tests and [pilot matrix](cluster-pilot.md#remaining-pilot-matrix)                                                                                                 | Narrower checks do not prove the complete current-release pilot matrix                                                                        |
| Performance measurements and operational progress                                                                | [Endurance measurements](endurance.md), [release status](../docs/release-status.md), structured CLI/API observations in the recorded workflows                                    | Measurements remain specific to their hardware and artifact; no current-source performance promise                                            |
| Installation and diagnosis by another operator                                                                   | [Installation guide](../docs/installation.md) and the still-unchecked operator entry in [the plan](../plan.md#open-qualification-checklist)                                       | The user confirmed no independent operator report is available; more agent-run tests cannot establish this requirement                        |

The interrupted 608-cycle endurance run is retained as a failure and is not the
1,000-cycle result. Likewise, earlier unflushed-storage and fixture failures
remain excluded from passing qualification. The audit uses the later completed
endurance report and the exact qualified archive bytes.

## Remaining actions

- Run installation and diagnosis with another operator and retain their actual
  report. An existing report can satisfy this only after its artifact, commands,
  diagnosis, and cleanup evidence are reviewed.
- Qualify additional invoking operating systems and broader packaged worker
  deployments on those actual platforms.
- Resume the explicitly deferred two-physical-host and storage-dependent work
  when those environments are available. Do not replace those gates with more
  same-kernel or RAM tests.
- Build and qualify a new compatible portable release for source formats 36/23,
  then finish the full pilot and cross-host recovery matrix against it.

The plan places standalone ngrok-style relays after pilot hardening and dynamic
shared workspaces outside the initial release. They are not silently counted as
implemented, and they are not substitutes for the outstanding qualification.
