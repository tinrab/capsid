# Old observation replay with a current command receipt

This exercise extends [old worker poll verification](stale-worker-observation.md)
to isolate observation handling from command-receipt validation. The full old
poll returns HTTP 409 because its receipt belongs to an earlier command. A second
request retains the exact old observation but uses the current receipt and
session from a genuine successful worker poll. Image requests and the volume
report are omitted. It must return HTTP 200 with an
acknowledgement naming the old instance, attempt, and observation sequence.

In both cases the newer attempt must keep its running state, exact live VMM
PID and start time, and private disk. Guest exec must still read exactly two
launch markers, one for each explicit start. The test then stops and removes
the instance and verifies actual termination and disk removal.

The first trial removed the receipt entirely. The controller correctly rejected
that request before observation handling because an established execution
channel requires its accepted receipt. That failed trial and its cleanup are
retained under `before-current-receipt`. The corrected fixture keeps the current
receipt and session from a successful worker poll. Only the observation is old.

## Evidence and reproduction

The unchanged portable archive is
`.artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz`, SHA-256
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
The run and audit are retained under `.artifacts/stale-observation-only/`.
The driver records both request hashes, the identical observation hash, both receipt hashes, and the returned observation acknowledgement. Private
payloads stay in fixture memory.

Use the command in [the preceding exercise](stale-worker-observation.md#run-and-evidence)
with a fresh report directory. The `--stale-observations` option now runs both
replays. Its thirteen checks also cover lost client deployment and scaling
replies, committed worker delivery and completion reply loss, controller
SIGKILL, worker reconnection, and cleanup. No runtime or protocol changes are
needed for this additional test.

The source and isolated NixOS worker use separate kernels and filesystems with
no host filesystem shares, and real nested KVM for the remote application.
Both kernels share physical hardware. Independent SSH readback checks remote
processes, fixture roots, service units, and shares before the outer VM exits.
The runner removes its writable disk, temporary store image, and private SSH
key. Local process identities are checked directly by the retained audit.

The Rust and Cargo inputs remain identical to the package that passed 406
workspace tests and Clippy with warnings denied. This exercise uses diagnostic
unjailed mode. It establishes handling of a genuine lower-sequence observation;
it does not establish every reordered or malformed message, physical-host
failure, or the complete cluster pilot gate.
