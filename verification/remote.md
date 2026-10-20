# SSH context verification

For archive transfer, native user-service installation, and the complete
installed-node workflow, see [installed-node acceptance](remote-installation.md).
The evidence below covers the original transport checks.

[`scripts/test_remote.py`](../scripts/test_remote.py) drives the real CLI through
a disposable OpenSSH server into a separate Cell daemon store. A second daemon
acts as a different target. Real Firecracker guests execute the workloads.
The client command environment contains only Cell and OpenSSH, and a syscall
trace checks that it opens no local KVM device, node database, or decoy socket.

The topology uses loopback SSH on one Linux host. It proves the transport and
target-selection behavior with actual SSH authentication, HTTP upgrades, vsock,
and KVM. It does not establish installation or operation between two different
machines or qualify macOS, Windows, or the deferred jailed execution path.

```sh
cargo test --workspace --all-features --locked -j 2
cargo clippy --workspace --all-targets --all-features --locked -j 2 -- -D warnings
cargo build --workspace --locked -j 2
uv run --no-project scripts/check_versions.py
uv run --no-project scripts/ssh_fixture.py
uv run --no-project scripts/test_remote.py \
  --cell target/debug/cell \
  --assets fixtures/builder/builder.json \
  --diagnostic-unjailed \
  --report-dir /tmp/cell-remote-evidence
```

Use a fresh report directory. The invoking account runs the disposable SSH
server on loopback with generated host and client keys. It changes no host SSH
configuration, users, home-directory files, or daemon permissions outside its
owned test state. Its private authorized-keys tree is under a shared temporary
ancestor, so only that disposable server disables `StrictModes`. Client host-key
verification remains strict. `ssh`, `sshd`, `ssh-keygen`, and `strace` come from
the existing development environment. Rust comes from the host and Python runs
through `uv`.

The default tests forwarding without a readiness probe. Add `--readiness-probe`
to repeat the workflow with an HTTP readiness check.

The driver checks:

- Explicit context precedence, saved active context, explicit local socket,
  incompatible target flags, and rejection of remote host-local commands.
- Concurrent configuration writers and private persisted file permissions.
- A quoted executable path through the actual SSH login shell.
- Host SSH separately from daemon access and guest exec.
- OCI byte import, selected-node caching, remote execution, output, and exit status.
- Binary exec streaming, a guest PTY with laptop dimensions, and local terminal
  restoration after execution.
- Actual SSH session termination while exec is running, followed by reattachment
  with its original request ID and one observed execution.
- Bidirectional file copy, upload receipt replay, and stopped-instance copy.
- Loopback forwarding through the HTTP upgrade and guest forwarding codec,
  including a 2 MiB response after client TCP half-close.
- Server-side rejection of an undeclared port and refusal to retarget an old
  forward after an instance name is reused.
- Controller restart, changed host keys, failed authentication, denied server
  socket access, and unavailable SSH without daemon fallback or VM replacement.
- Application cleanup, SSH helper termination, and bounded control-master expiry.

The report retains the exact driver source, executable hash, guest bundle,
syscall trace, stderr logs, process identities, and any failure state. A pass
removes owned node and SSH state after cleanup. The SSH fixture's `disconnect`
operation terminates only descendants of its own listener and checks PID start
times before signaling.

Unit tests independently cover configuration serialization under concurrent
writers, invalid stored configuration, endpoint validation, remote quoting,
restricted forwarding syntax, and the SSH framing protocol. The framing test
uses a transport buffer smaller than a frame to force partial reads and writes.
It verifies independent EOF and a large reverse response without closing the
underlying pipe, and rejects truncated or oversized frames.

## Remaining qualification

Run the same application workflow from a separate invoking machine against an
installed owned server. Confirm that publication binds on the server and the
explicit forward binds on the invoking machine, with distinct network and
filesystem namespaces. The loopback fixture cannot prove that physical setup.
Native remote installation and packaged-node deployment remain separate gates.

## Recorded evidence

The implementation passed 165 Rust tests, warning-denied Clippy, formatting,
and all 22 generated version checks. Real-KVM diagnostic reports:

| Report directory                     | Checks | Coverage                                                                                                                   |
| ------------------------------------ | -----: | -------------------------------------------------------------------------------------------------------------------------- |
| `/tmp/cell-remote-verified`          |     18 | SSH contexts, streaming, PTY, actual session loss, forwarding with HTTP readiness, failure handling, and transport cleanup |
| `/tmp/cell-remote-no-probe-verified` |     18 | The same workflow with no configured readiness probe                                                                       |
| `/tmp/cell-remote-exec-regression`   |     21 | Existing local exec, terminal restoration, identity, backpressure, and reconnection                                        |
| `/tmp/cell-remote-jobs-regression`   |     14 | Existing finite results, retries, timeout, uncertainty, replay, volumes, and cleanup                                       |

All four reports use normal executable SHA-256
`df72797bc215225808ffa35e6e184c930bf82d351dc27e65b348a4a9f972e426`.
Each SSH report retains its exact driver source. The reports use the existing
builder bundle and application runtime; no guest image format or controller
schema change was required. SSH stdio protocol 1 and TCP attachment protocol 1
are separate capabilities from the guest forwarding protocol.

The SSH and job reports have no retained state directory or cleanup error, and
an independent audit rechecks their recorded process identities. The local
exec driver reports terminal success after explicit stop/removal and deletes
its state; it does not record the same process-identity fields. The audit also
checks for live Cell or Firecracker processes using its test-state prefix.
Audit results are in `/tmp/cell-remote-verification-audit.json`.
