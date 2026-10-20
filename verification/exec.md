# Interactive exec verification

Verified on 2026-10-18 using Linux 6.18.56, the pinned Firecracker 1.17.0,
and real KVM guests. All VM acceptance results below use the explicit diagnostic
runtime. Jailed deployment qualification remains deferred.

## Results

| Check                                                                                          | Result    | Evidence                                       |
| ---------------------------------------------------------------------------------------------- | --------- | ---------------------------------------------- |
| Streaming commands, terminals, reconnection, offsets, limits, and converted non-root OCI image | 22 passed | `/tmp/cell-exec-sessions-8/report.json`        |
| OCI process configuration and existing exec behavior                                           | 17 passed | `/tmp/cell-session-process-1/report.json`      |
| TCP publication, half-close, large responses, restart, and cleanup                             | 12 passed | `/tmp/cell-session-publications-1/report.json` |
| Public DNS, HTTP, HTTPS, restart, and isolated execution                                       | 8 passed  | `/tmp/cell-session-internet-1/report.json`     |
| Workspace tests, including all features                                                        | 71 passed | `/tmp/cell-session-rust-2.log`                 |
| Final agent tests after test cleanup                                                           | 6 passed  | `/tmp/cell-session-agent-tests-1.log`          |
| Workspace Clippy, all targets and features, warnings denied                                    | Passed    | `/tmp/cell-session-clippy-4.log`               |

Formatting, Python checks, and `git diff --check` passed. The six final agent
tests are included in the workspace count, not six additional tests.
The four VM suites total 59 acceptance checks. A final process scan found no
remaining VMMs, test daemons, network lease helpers, DNS workers, or slirp uplinks.

The exec driver passes 524,288 binary bytes through stdin and stdout, then
exercises a command that writes 1 MiB before reading its input. A separate
1 MiB output test leaves the client unread for three seconds and receives every
byte after resuming. Neither test reports a history gap while attached.

The terminal driver checks the size before the command starts, later resizing,
foreground-job Ctrl-C, shell Ctrl-D, actual exit codes, and restoration of local
terminal settings and descriptor flags. It disconnects with input buffers full,
reconnects to the original command, and verifies one side effect. It also crashes
the controller during a terminal session, restores the client terminal, restarts
the controller, and obtains the original command's exit status from the same VM
attempt.

An unattached producer first blocks on its bounded output buffer, then completes
after the 30-second first-attachment grace. The driver retrieves bounded history
with an explicit gap. Sixteen concurrent commands are admitted; a seventeenth
fails before creating its marker file while management remains usable. Instance
stop and removal collect the commands and owned attempt resources.

Reconnecting at the final output offset returns the retained exit result without
replaying output. Requesting a future offset fails before granting an attachment.

The converted OCI fixture runs as image user `alice`, UID 1001, primary GID 1002,
and supplementary GID 1003. Both pipe and PTY execution inherit the image working
directory and group access. Host environment variables do not enter the guest.
An older management-v2 runtime rejects streaming before command creation and
continues to support ordinary exec.

## Artifact identities

The CLI checksum is shared by all four acceptance suites:

```text
CLI:              7ad8683806fc2847117712626468dd323bf81dfaa72ce18d96118c2d66778ed1
exec driver:      75816c6150b5b4c9fd4cf73cc0af396a0ee1365c86c9d5688653b39b4b76a15b
kernel:           c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92
prepared runtime: 808fa9db08a16a8bb88bc41b418541bc938f7347074c66a6a5084a2796c75fc6
bundle runtime:   f5cf1ecb76c3db5d12ca133865a8b11a4500487b8581b32239a650cb38e31f0b
builder:          58b4bebe6fb8fce40a7cfe5653d603d7f9969984b6143ce9515eb03f1a3516bf
older runtime:    653cfcc02876149d1caf172c93ecf79b9415a6566c8e561bdd0d4eb505e2301e
OCI fixture:      9e7733f5a01a1622a8e66587f01a3109c9eff8f4f0d7d39273fbc4fbccdaaad1
```

The prepared fixture and OCI bundle have distinct runtime artifacts. Each
report identifies its actual inputs; a prepared-fixture pass alone does not
establish converted-image behavior. The guest bundle remains schema 6 with
management protocol 2, builder protocol 2, and optional streaming protocol 1.
Runtime and builder content hashes enter conversion identity. Streaming support
is queried from the running guest before process creation.

## Regression cases found during development

The failed reports are retained alongside the successful reports:

- `/tmp/cell-exec-sessions-1` and `-2` exposed a resize observation race. The
  driver now waits for an observable guest size change rather than assuming the
  next command follows SIGWINCH delivery.
- `/tmp/cell-exec-sessions-4` lost the first 40,960 output bytes before attachment.
  The first-attachment grace now preserves that prefix with backpressure.
- `/tmp/cell-exec-sessions-5` could not promptly reconnect after disconnecting
  with full input buffers. The daemon now observes client socket shutdown
  independently of its blocked copy. The guest also checks socket shutdown,
  and attachment-only retries cover release scheduling without launching a new
  command.

The agent's reaper now skips retained terminal process records if the guest
later reuses their PIDs. A unit test verifies that an old exit result cannot be
overwritten by a newer process with the same numeric PID. Another checks that
one-byte output cannot grow chunk metadata without bound and that backpressure
protects unread bytes. The protocol decoder test sends frames one byte at a
time across a nonblocking Unix socket and rejects an oversized header before
reading its body.

See [command execution](../docs/exec.md) for the contract and reproduction commands.
Reports under `/tmp` are local evidence; the repository-owned acceptance driver
recreates the checks on another suitable host.
