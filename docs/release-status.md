# Local release status

No release candidate covers the current source. The last candidate,
`0.1.0-alpha.3` below, predates the replicated controller, ledgers, the guest
socket and its children, brokered egress, automatic restart on enrolled
workers, and the single-version state contract
([protocol versions](versions.md)); its state cannot be opened by the current
source. All execution remains diagnostic for trusted applications.
Hostile-code containment remains unqualified.

The current source passes `just lint` and `just test`, and the guest-protocol,
restricted-network, and crawler-swarm acceptance drivers described in
[development](development.md), on one host.

## Last candidate (alpha.3)

| Artifact                                                                                       | State formats                            | Recorded acceptance                                                                      |
| ---------------------------------------------------------------------------------------------- | ---------------------------------------- | ---------------------------------------------------------------------------------------- |
| [Alpha candidate](../.artifacts/alpha3-storage-1b1ba0ca/cell-linux-amd64-0.1.0-alpha.3.tar.gz) | Controller 36, worker 23, guest bundle 7 | 105 checks across eight drivers, including complete normal persistent-storage acceptance |

The candidate includes the removal-retry fix found during
[persistent-storage exploration](../verification/storage-exploration.md). Its
11 dedicated volume checks pass against the packaged CLI and guest assets.

The archive SHA-256 is
`44fb06de95f5d3af7bb827178c4f6e9902c82c137c696f2957585a9a8d3dee66`.
Its CLI SHA-256 is
`24f6fb7a3996b4f8826e25a7993cf29160ce03e3b75a0fef2d296e0671ec238e`.
The archive contains its identified CLI, guest agent, builder, kernel, Firecracker
1.17.0, and their required runtime tools and trust roots.

See [native alpha acceptance](../verification/alpha-native.md) for commands,
identities, results, measurements, and limits. Portable execution passes with Nix
and the checkout hidden. The new installer defaults and local CLI discovery pass
against a real user service. A genuine upgrade from the earlier quiet-supervisor
archive preserves running workloads and rejects an incompatible downgrade.

All eight drivers use persistent Btrfs storage under `/var/tmp`. Application, job,
and dedicated volume reports pass without deferred named-volume cases.
The cluster checks use distinct worker and proxy loopback addresses on one Linux
kernel and routing table. They establish functional communication and recovery
for that topology. They do not qualify separate physical hosts or power-loss durability.

Follow [installation](installation.md) for the candidate's user-service workflow.
The [alpha contract](alpha.md) defines supported inputs and experimental features.

## Source checks

The source tier passes 459 Rust tests, with one native VM test ignored, and five
installer bootstrap tests and three scratch-placement tests. Clippy with warnings denied, Rust and Python formatting,
Python lint, version metadata, documentation links, and a linked CLI build also
pass. See [the source report](../verification/alpha-setup.md) for scope and source
identities. Native acceptance above uses the candidate's identified static CLI.

## Earlier archives

These archives retain their own evidence. Their results do not automatically
qualify the current candidate, and current checks do not extend their scope.

| Artifact                                                                                        | Recorded evidence                                                                                                                                                                      |
| ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Alpha.2 candidate](../.artifacts/alpha2-native-82c568ae/cell-linux-amd64-0.1.0-alpha.2.tar.gz) | Controller 36, worker 23; [92 native checks](../.artifacts/alpha2-native-82c568ae/summary.json) with named-volume acceptance deferred; contains the removal-retry bug fixed in alpha.3 |
| [Alpha.1 candidate](../.artifacts/alpha-native-29p1oek4/cell-linux-amd64-0.1.0-alpha.1.tar.gz)  | Controller 36, worker 23; [89 native checks](../.artifacts/alpha-native-29p1oek4/summary.json), with persistent-volume and operator acceptance open                                    |
| [Quiet-supervisor archive](../.artifacts/quiet-supervisor-release/cell-linux-amd64.tar.gz)      | Controller 35, worker 22; 406 Rust tests and 45 diagnostic checks for VM survival, cluster faults, fresh execution, and compatibility                                                  |
| [Recovery-volume archive](../.artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz) | Controller 35, worker 22; 406 Rust tests and 55 checks for remote recovery, standalone restore, fresh execution, and compatibility                                                     |

The quiet-supervisor archive SHA-256 is
`abd9ac1a80108019258e6e02ea794cf7ec64bf9f7c09b7d1a149c2e3d184f470`.
Its CLI SHA-256 is
`4e0ca5abff0126a4dfed47ee1e35df3d9ed28f12928ac3f14a2412a106c11e02`.
It is the genuine predecessor used by the current candidate's upgrade check.
[Quiet-supervisor qualification](../verification/quiet-supervisor.md) records its
storage-exhaustion result. Its [memory-pressure checks](../verification/worker-memory-pressure.md)
use independent kernels on shared physical hardware.

The recovery-volume archive SHA-256 is
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
Its CLI SHA-256 is
`fb8cdcd2daf230cb4d46ee1ba6daf242ce2cdbc6c66fae70c048323e1ca79173`.
See [remote storage recovery](../verification/remote-volume-recovery.md),
[installed state restoration](../verification/installed-state-restore.md), and
[worker disk pressure](../verification/worker-disk-pressure.md) for exact limits.

The quiet-supervisor and recovery-volume archives predate managed secrets. The current candidate includes that
implementation and declares explicit service-key configuration support. Existing
[secret verification](../verification/managed-secrets.md) covers source-level
management, delivery, and key configuration. The new candidate's ordinary-app
acceptance uses a keyless service and does not qualify encrypted backup durability
or key reconfiguration.

## Open qualification

- Normal named-volume lifecycle acceptance passes on this host. Storage-stress and
  durability-fault qualification and host filesystem remediation remain deferred.
- Installation and diagnosis by another operator remain unverified.
- Jailed-system and additional physical-host qualification remain deferred.
- The full [pilot fault matrix](../verification/cluster-pilot.md#remaining-pilot-matrix),
  broader cross-host recovery, additional invoking operating systems, and broader
  packaged worker deployments retain their separate gates in plan.md.
- Controller key reconfiguration and physical backup durability remain unfinished.

The [alpha checklist](../todo.md) tracks the remaining first-release work. Public
reverse tunnels and dynamic shared workspaces remain later capabilities.
