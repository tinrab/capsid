# Remote dispatch verification

The CLI runs detached applications on an explicitly selected enrolled worker:

```sh
cell run -d --node "$NODE_ID" --name app demo
cell stop app
cell start app
cell stop app
cell rm app
```

The controller owns intent and operation receipts. The worker receives commands,
downloads immutable prepared artifacts over mTLS, and reconciles its own journal.
It does not create a worker-side controller database. The qualified native
exercise uses separate controller and worker profiles on one Linux kernel.

## Delivery and recovery

Controller schema 26 stores one ordered delivery channel per node, immutable
pending command payloads, assignment fingerprints, and observation receipts.
These records participate in independent accepted controller history. Rebuilding
the controller projection retains the pending payload and its original sequence.
An inconsistent worker receipt fences dispatch instead of resetting the channel.

Commands enter the worker journal before execution. Image acquisition runs
separately from control polling. A pending application waits for a complete image;
a failed download cannot hold up another VM's stop command. After agent restart,
accepted intent identifies any missing image that still needs acquisition.

Each execution request requires a registered client certificate, current agent
and controller session identities, and a fresh heartbeat. Revocation and session
changes serialize with request authorization. The existing controller actor owns
all execution mutations through its bounded queue. Shutdown drains accepted
operations before releasing state ownership.

Observations require durable command acceptance and the assigned current attempt.
Older observations cannot overwrite a newer attempt. Terminal application state
does not replace worker termination proof. Start requires that proof; removal
requires resource cleanup. Completion logs reach controller storage before
automatic removal is authorized.

The controller checks the worker's 128-instance admission bound before publishing
new intent. This prevents a rejected admission from occupying the node's ordered
channel and blocking control. It is not a CPU or memory reservation scheduler.

Worker schema 15 protects the assigned-node field from older executables that
would drop it during serialization. A genuine schema-14 agent refuses the new
profile without changing its identity or stopping its surviving VM.

## Image authorization and integrity

Workers request bounded artifact chunks for an assigned instance and image.
The controller authorizes each request against the registered session and checks
the digest against that image's manifest. Unauthenticated clients, unknown
digests, other image selections, superseded sessions, and revoked credentials
cannot fetch content through this endpoint.

The worker reserves cache publication space, checks exact lengths and digests,
and publishes the complete prepared image before its runtime can boot it.
Management traffic stays in the host-side authenticated connection. Guests do
not receive the controller's registry credentials or worker certificate keys.

An independent Python TLS client initially rejected certificate chains whose
leaf and issuer shared rcgen's default subject. Server and worker leaves now
have distinct subjects and authority key identifiers. The strict verifier and
authorization checks pass with certificate verification enabled. Existing CA
identity and trust pins remain unchanged during upgrade.

## Qualified release

The archive is `.artifacts/remote-dispatch-ready/cell-linux-amd64.tar.gz`,
38,872,496 bytes, with SHA-256
`2ac31daf4a92ace3e2a9a6141c1363ce1bbe0baf7fd129cb273ed7b8800dd39a`.
Its CLI SHA-256 is
`48a76c7e78c41b178679bf561df4f849abd0459eb7b6216d65bdfeb23d3b51fb`.
State versions are controller 26 and worker 15. Firecracker 1.17.0 and trusted
guest inputs match the genuine controller-25, worker-14 predecessor, whose
archive SHA-256 is
`1d6aaf9af66adb866a1df5dcdcbd49ad7f4ff8095a1cebe5f3f344cb6135f981`.

All 295 workspace tests passed with all features enabled. Clippy passed with
warnings denied. Added cases cover stable delivery after controller recovery,
receipt and proof requirements, conflicting and delayed observations, automatic
completion, capacity admission, and transport-manifest digest conversion.

The portable archive passed 118 native checks:

| Exercise                                                       | Checks |
| -------------------------------------------------------------- | -----: |
| CLI remote dispatch, image transfer, authorization, and faults |     13 |
| Accepted-intent runtime and recovery fence                     |      8 |
| Worker sessions                                                |      8 |
| Enrollment and credentials                                     |     11 |
| Node identity and SSH selection                                |      7 |
| Authority binding                                              |      3 |
| Controller recovery and migration ordering                     |      8 |
| Cold restoration and offline inventory                         |     17 |
| Installer format compatibility                                 |     13 |
| Six upgrade interruption points                                |     30 |

`scripts/test_remote_dispatch.py` drives the real CLI. It cancels a client after
acceptance and replays the original request, checks all downloaded image bytes,
tests authorization with an independent TLS client, kills and restarts controller
and worker processes, verifies private data after restart, and checks revocation.
It also exhausts the worker cache budget while another VM runs, then proves stop
and cancellation progress without launching the blocked application. Automatic
completion retains controller logs after worker resource removal.

The remote driver supplies neither fixture commands nor image files directly to
the worker. Its Rust probe only inspects guests for data verification. The older
accepted-intent runtime fixture remains a separate regression exercise.

Frozen sources, drivers, and results are under `.artifacts/remote-dispatch-ready`.
The audit checks archive identity, report agreement, source hashes, and unchanged
guest inputs. All 166 recorded final-test process identities ended before state
removal. Sources match the qualified snapshot.

## Remaining cluster work

Qualification uses real diagnostic unjailed microVMs on one kernel. It does not
establish cross-host operation or production isolation. Detached instance
selection is available; workload placement, reservations, multi-node scaling,
drain, proxy attachments, ingress, and expired-credential recovery remain in
[the cluster checklist](../plan.md#open-qualification-checklist). Whole-cluster
rollback still requires explicit ownership reconciliation and coordinated
backups; session counters do not make arbitrary history restoration safe.
