# Accepted worker intent verification

An enrolled agent can reconcile durable execution intent without a controller
database on its worker. It uses the existing VM runtime and independent
supervisors. This is the execution backend for cluster workers. Controller
command delivery, placement, and authenticated image transfer remain incomplete.

## Commands and ownership

Worker schema 14 adds accepted intent, retained attempt ownership, an ordered
command receipt, and pending observations to `worker.db`. Controller schema stays 25. Startup refuses missing modern execution tables instead of reminting history.
The worker refuses unrecognized execution that still owns resources.

Each delivery names the enrolled cluster, node, current agent incarnation, and
accepted controller epoch. The command carries a separate durable per-worker
sequence and a complete retained attempt set. The worker commits acceptance
before returning its receipt or executing intent.

The receipt hashes the canonical typed command. An identical retry returns the
same receipt. Gaps, conflicting retries, and superseded session envelopes fail.
Reconnection can carry the same command in a newer valid session without
replacing its execution identity or discarding newer local observations.

A new attempt requires termination proof for its predecessor and keeps the
original instance disk. Commands cannot reassign an attempt to another instance,
reuse an older execution record, or drop history while its resources remain
owned. The backend allows at most 128 active accepted instances and uses the
existing limit of 16 historical attempts per instance.

## Observations and disconnected execution

The runtime consumes `IntentStore`. The local controller implements that
interface through its existing accepted-history store. An enrolled worker
implements it through its worker journal. The worker does not create a separate
controller authority or generate new desired state from its observations.

The enrolled agent reconciles on a dedicated thread even while its controller
is unavailable. Normal agent shutdown joins that thread before releasing the
state lock. Existing VM supervisors continue independently. A recovery fence
blocks startup before the agent opens its journal.

Every changed local observation has a durable per-instance sequence, current
command sequence, attempt identity, and worker ownership record. Application exit
and termination proof are separate facts. A later cleanup proof advances the
observation sequence even if application state stays unchanged. Repeated
identical facts do not generate new versions.

The pending outbox retains cumulative observations until their exact attempt
and sequence are acknowledged. An older acknowledgement cannot clear newer
facts. Automatic completion retains bounded application and serial logs. It
waits for controller-authorized removal before deleting instance resources.

## Runtime evidence

All 290 workspace tests pass with all features enabled. Clippy passes with
warnings denied. The added tests cover durable replay, session and sequence
fences, predecessor proof, completion retention, modern-state corruption,
unrecognized ownership, and acknowledgements after a newer termination proof.

Review found that an initial candidate could accept an attempt ID with an old
removed-execution record outside its accepted-intent graph. The regression test
fails against that code and passes after acceptance checks actual retained
worker ownership as well. The failing source and log remain under
`.artifacts/worker-intent-ready/ownership-baseline-source` and
`ownership-baseline.log`.

The native driver is `scripts/test_worker_intent.py`. It uses the actual
`cell worker` process, real mTLS enrollment and heartbeat connections, and real
diagnostic unjailed Firecracker VMs. A local Rust fixture injects commands through
the journal API and copies verified prepared image files. Its source and binary
digest are retained with the reports. The fixture does not establish network
command dispatch or an authenticated artifact-download path.

The runtime exercise checks these behaviors:

- Accepted intent boots one VM, and an identical retry preserves its process.
- Controller loss preserves running execution and guest data.
- Agent SIGKILL and reconnect adopt that same VM and reject the old envelope.
- Stop produces actual termination proof that an older acknowledgement cannot erase.
- A controller-selected restart uses a new attempt and the original private disk.
- Explicit removal collects retained attempts after termination.
- Automatic completion retains logs and waits for explicit removal intent.
- A recovery fence refuses agent startup without changing accepted journal bytes.

## Qualified archive

Use `.artifacts/worker-intent-ready/cell-linux-amd64-final.tar.gz`,
38,581,348 bytes, with SHA-256
`1d6aaf9af66adb866a1df5dcdcbd49ad7f4ff8095a1cebe5f3f344cb6135f981`.
Its CLI SHA-256 is
`c9410c86fc039764c12807d59ad908c65deaece3de24752088ac850859fdb09b`.
Firecracker 1.17.0 and trusted guest artifacts are unchanged from the genuine
controller-migration predecessor, whose archive SHA-256 is
`0cd146d5aa0dc0e23c87187464820575717bb96cf20438834b7401e3dd8ef954`.

The final archive passes 105 native checks:

| Exercise                                      | Checks |
| --------------------------------------------- | -----: |
| Accepted-intent VM runtime and recovery fence |      8 |
| Worker sessions                               |      8 |
| Enrollment and credentials                    |     11 |
| Node identity and SSH selection               |      7 |
| Authority binding                             |      3 |
| Controller recovery and migration ordering    |      8 |
| Cold restoration and offline inventory        |     17 |
| Installer format compatibility                |     13 |
| Six upgrade interruption points               |     30 |

Reports and frozen drivers have the `-final` suffix under
`.artifacts/worker-intent-ready`. `source-final.json` identifies the frozen source
snapshot. The audit verifies archive and CLI bytes, report agreement, unchanged
guest inputs, and the ownership regression. All 147 recorded final-test process
identities ended before test-state removal. The current source matches the
qualified snapshot. The default development CLI was rebuilt after feature tests.

These checks run on one Linux kernel. The remaining distributed work is in
[the cluster checklist](../plan.md#open-qualification-checklist). Backup and restore
still require the fences and ownership reconciliation in [backup.md](../docs/backup.md).
