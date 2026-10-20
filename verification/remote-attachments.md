# Remote attachment verification

Enrolled workers support live application and serial log reads, ordinary exec,
and interactive exec. The protected controller API selects an instance and VM
attempt. A short-lived ticket authorizes one operation on that worker, and the
worker opens an outbound mTLS HTTP upgrade to claim it. No inbound worker port
or guest network access is required.

The transport remains separate from durable execution delivery and artifact
downloads. Controller schema 29, worker schema 18, registry schema 2, and guest
protocol 2 remain unchanged. New agents advertise `attachment_version = 1`.
Older agents still execute accepted workloads and report an explicit upgrade
requirement when live attachments are requested. Retained completion logs keep
working through the controller independently of worker connectivity.

## Identity and lifetime

The controller binds each ticket to a node, instance, attempt, and operation.
An authenticated worker session can poll and claim only its own tickets. Once
issued to a session, a ticket cannot move to its replacement. A ticket expires
after four seconds and can be claimed once. The worker checks its journal's
accepted instance and attempt before reading files or connecting to guest vsock.
Control operations additionally require the current running attempt.

The CLI resolves the instance UUID and pins exec creation, status, and attachment
to the selected attempt. It prints both the request UUID and attempt UUID.
Explicit `exec --attempt` preserves that choice across invocations. Retrying
after VM replacement rejects the old attempt instead of executing in the new
VM. Replaying a creation within the same guest boot uses its existing command
receipt. Attaching never creates a command.

The controller rechecks certificate authorization, session identity, heartbeat
freshness, and accepted ownership while a stream is active. Revocation and
session replacement close streams. Controller shutdown cancels and joins its
relay tasks. Closing a transport leaves guest commands and independent VM
supervisors running; reconnection uses their retained command state.

Pending and active channels share limits of 32 globally and eight per worker.
Metadata and lifecycle control have separate capacity. Relays use bounded 8 KiB
buffers in each direction. Guest framing, command output retention, input
limits, and PTY behavior keep the existing streaming protocol. A result crossing
either local vsock or remote transport validates log offsets and output sizes.
The controller does not persist stream chunks in its control database.

## Slow terminal regression

The saturation exercise reproduced a CLI bug affecting local and remote PTYs.
Duplicating stdin shares its file status flags, often with stdout. Making that
duplicate nonblocking also made stdout nonblocking; a full terminal then returned
`WouldBlock` and closed an otherwise healthy attachment.

The CLI now reopens its owned stdin descriptor with an independent nonblocking
file description and verifies the file identity. It leaves the caller's status
flags unchanged while streaming. Ordinary files keep the direct read path.
Failure to obtain an independent pollable descriptor occurs before command
creation. The root-cause reproduction uses actual Linux PTY descriptors, and the
native test checks descriptor flags while all eight attachments are active.
The first reader stops draining a continuously producing command. All eight
channels remain counted, a ninth operation fails before its side effect, and
stop still completes in under 15 seconds.

The initial trials and corrected checks remain under
`.artifacts/remote-attachments-ready/`. One failed trial's cleanup encountered
the same blocked terminal. Its separate `working-full-cleanup.json` records
identities recovered from state files and `/proc`, verifies their death, and
records removal of that owned temporary root.

## Native exercise

`scripts/test_remote_attachments.py` uses actual enrollment, mTLS, immutable image
transfer, and Firecracker VMs. Its twelve checks cover:

- A genuine preceding agent keeps its VM running and reports the missing
  attachment capability.
- Agent upgrade preserves the VMM identity and private disk inode while exposing
  current application and serial log reads.
- Ordinary exec preserves separate output, exit status, and command replay
  without repeating a private-disk side effect.
- Pipe mode preserves binary input, output, and EOF.
- PTY mode preserves initial size, resize, exit status, and terminal restoration.
- A detached command survives controller and agent restarts and resumes with
  the same command count, VM, and disk.
- Missing or incorrect attempt preconditions reject creation without effects.
- The worker listener rejects missing client identity and stale sessions.
- Eight active channels, including a blocked reader, retain their admission
  slots while lifecycle control progresses.
- A replaced VM rejects the old command's explicit attempt on replay.
- Ordinary removal collects remote execution files without a worker controller
  database.
- Revocation closes an active channel while the agent is paused. The controller
  needs no cooperation from that process, and the VM remains live. The client
  restores its terminal before exiting.

Four broker tests cover cross-node tickets, session changes, expiry, duplicate
claims, cancellation, global and per-worker limits, byte limits, and authoritative
attempt checks. A protocol test rejects overflowing offsets and excessive output.

## Qualified package

The archive is `.artifacts/remote-attachments-ready/cell-linux-amd64.tar.gz`, with
39,158,268 bytes.

```text
archive SHA-256: 34e797b83d97a17228aab81cb3fa1ba15f61845a6fe47caf699ba95b4568b6b3
CLI SHA-256:     17db3b35b1920b2129a76151aa7aed862165eb7d550fb2d07f3006758af93c77
```

The genuine preceding history-collection archive has SHA-256
`937ba2a0d7d607df007c209d27c7d524c695b2f307b4b8d33d19bda98da0975a`.
Firecracker 1.17.0 and packaged guest inputs remain byte-identical. This increment
adds ephemeral transport and API capabilities without changing database formats.

All 313 workspace tests pass with all features. Clippy passes with warnings
denied. The exact portable executable passes 69 native checks:

| Exercise                                                      | Checks |
| ------------------------------------------------------------- | -----: |
| Remote logs, exec, reconnects, channel limits, and revocation |     12 |
| Remote history collection and 40 retained executions          |      7 |
| Local streaming, terminal behavior, and converted OCI users   |     21 |
| Forward upgrade at all six interruption boundaries            |     29 |
| Total                                                         |     69 |

The upgrade count is 29 because database versions remain unchanged; there is no
new incompatible-format refusal to exercise. The history regression still uses
the earlier schema 28/17 finite-job archive for its worker upgrade.

`.artifacts/remote-attachments-ready/audit.py` verifies the archive, 279 frozen
source and helper files, qualification driver hashes, all six upgrade reports,
channel counts, and process cleanup. Its machine-readable result is `report.json`
in the same directory. All 157 recorded qualification identities and 90 additional
trial or recovered cleanup identities have ended. Temporary unpacked package
and build inputs have been removed; the release, predecessor, sources, and
reports remain available.

Run the feature exercise with:

```sh
uv run --offline python scripts/test_remote_attachments.py \
  --archive .artifacts/remote-attachments-ready/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-history-ready/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-remote-attachment-report \
  --diagnostic-unjailed
```

## Scope

These exercises use separate controller and worker profiles on one Linux kernel
in diagnostic unjailed mode. They do not qualify physical cross-host execution
or production containment. Remote copy, management guests, named volumes,
service ingress, drain, and expired-credential recovery remain open.
The subsequent [remote copy release](remote-copy.md) adds running-instance file
transfer and repeats this attachment exercise against its portable executable.
