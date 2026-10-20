# Execute commands inside an instance

Open a shell in a running instance:

```sh
cell exec -it web -- sh
```

The image must contain the requested executable. Cell does not install a shell
into application images. Commands inherit the main application's resolved user,
supplementary groups, environment, and working directory. Use `--user`,
`--workdir`, and `--env` for explicit overrides, as with ordinary exec.

`-i` streams stdin and output. `-t` allocates a guest controlling terminal and
requires local terminals on stdin and stdout. The initial terminal dimensions
are applied before execution. Later window changes reach the guest's foreground
process group. Ctrl-C interrupts its foreground job, and Ctrl-D has the meaning
assigned by the guest terminal. Exiting a shell leaves the main application
running. Cell restores local terminal settings and descriptor flags when the
command exits or the connection fails.

Use `-i` without `-t` for binary transfers and pipelines:

```sh
cell exec -i web -- cat < input.bin > output.bin
```

Pipe mode preserves separate stdout and stderr and closes guest stdin after
queued input when local stdin reaches EOF. PTY mode combines stdout and stderr;
its line discipline controls byte translation and EOF. Exec returns the actual
command exit code, or `128 + signal` for a signal exit. Local SIGINT, SIGQUIT,
and SIGTERM are forwarded to the guest foreground group or pipe command group.
A local SIGHUP detaches the client.

## Disconnect and reconnect

The guest owns the command and its descriptors. Losing the client or daemon
connection leaves the command and main application running. There is no default
command or attachment idle timeout. Instance shutdown still collects all guest
processes.

Cell prints an exec request UUID and VM attempt UUID on stderr. Supply an explicit UUID to make
reconnection convenient:

```sh
cell exec -it --request-id 9b09f427-93b2-474b-8cf3-41d2da236b97 web -- sh
```

After disconnecting, repeat that command with its original UUID, argument array,
overrides, and `-i`/`-t` choices. Cell attaches to the original execution. If it
already ended, Cell returns its retained output and exit result. A different
command or mode using that UUID is rejected. Request identity is shared with
noninteractive exec, so changing modes cannot execute a command twice.

One client owns a command's attachment at a time. Output defaults to the first
retained byte. When a connection fails, Cell reports its next output offset;
pass `--output-offset NUMBER` when retrying to avoid replaying bytes already
received. Offsets count stdout and stderr bytes together. Missing retained bytes
produce an explicit gap diagnostic. Input is a live stream and is not replayed
on reconnect. Once the guest receives pipe EOF, that input remains closed.

Commands and history belong to one VM boot. If the instance is lost, Cell cannot
recover that execution or infer its outcome. Attachment lookup never creates a
process.

An explicit `cell start` creates a new boot with a new exec request namespace.
Old terminal sessions and exec results cannot be recovered in that attempt.

Preserve the printed attempt when retrying across controller or worker outages:

```sh
cell exec -it web --request-id REQUEST_UUID --attempt ATTEMPT_UUID -- sh
```

The CLI resolves the instance UUID and pins its attempt before creating a
command. An explicit `--attempt` preserves that choice across invocations.
If the VM changed, Cell rejects creation, status, and attachment requests for
the old attempt. It does not execute the command in the replacement VM.

## Remote workers

The same commands work for instances assigned to enrolled workers. The agent
must advertise `attachment_version = 1` and have an online authenticated session.
Upgrade the controller first. A preceding controller still accepts local exec
through a current CLI; remote exec and explicit `--attempt` require the newer
controller capability.

The worker opens a separate outbound mTLS channel for each operation. No
additional inbound worker port is required. The controller authorizes the
instance and attempt, and the worker checks its accepted execution graph before
connecting to that guest. Live `logs` reads use these channels too. Completed
log tails remain available from controller retention when the worker is offline.

The controller allows 32 remote channels in total and eight per worker, counting
pending requests and active streams together. A slow reader applies backpressure
within bounded relay buffers. It does not block lifecycle control. Pending
tickets expire after four seconds. A disconnected creation response can leave
the command outcome uncertain; preserve its request UUID and attempt when
retrying. The transport never repeats command creation.

Worker session replacement, revocation, controller shutdown, and loss of the
authorized attempt close the channel. Closing a channel releases the attachment;
the guest command and VM remain independent. Running instances also support
[remote copy](copy.md#enrolled-workers) on a capable agent. Stopped copy uses
worker management guests. [Service ingress](ingress.md) uses a separate direct
data path. See
[remote attachment verification](../verification/remote-attachments.md).

## Resource and compatibility contract

Each guest allows 16 active streaming commands and 16 attachments. The daemon
also bounds its concurrent streaming connections to 16. Ordinary exec and
streaming exec share a history limit of 256 commands per boot. Entries are
retained instead of evicted, so a late creation retry cannot repeat side effects.

Each command retains up to 64 KiB of output in at most 64 chunks. Pending input
has a separate 64 KiB bound. Frames have a 64 KiB encoded limit and carry at most
4 KiB of input or output data. Active attachments apply backpressure instead of
dropping unread output. A newly created command preserves initial output for up
to 30 seconds while waiting for its first attachment. After that grace, or after
an attachment disconnects, the agent drains output into bounded history and
reports any overwritten bytes on reconnection. A disconnected command can keep
writing without filling a host-side log file.

Streaming exec is an optional guest service, version 1, negotiated through a
side-effect-free management request before command creation. Older running
guests continue to support their existing commands. Streaming requests against
them fail explicitly. Rebuild guest assets, restart the daemon with the updated
bundle, prepare or import the image again, and start a new instance to obtain
the new service. Current runtime hashes enter the preparation cache key, so
rebuilding application artifacts uses the updated runtime.

The protected Unix API exposes `POST /v1/instances/INSTANCE/exec-sessions` for
idempotent creation and an HTTP `cell-exec-v1` upgrade at
`GET /v1/instances/INSTANCE/exec-sessions/UUID/attach?offset=NUMBER`. The daemon
authorizes the current instance attempt, connects to guest vsock port 1027,
and proxies bounded buffers outside the controller actor. Client API responses
never contain host VM paths. Attaching performs no executable lookup or launch.

## Reproduce the acceptance checks

Use the host Rust toolchain inside the Nix development environment:

```sh
cargo build --locked -p cell-cli
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/test_exec_sessions.py \
  --diagnostic-unjailed --report-dir /tmp/cell-exec-evidence
```

Choose a new report directory. The driver creates host PTYs and exercises the
actual CLI, daemon, vsock transport, and guest processes. Reports retain binary
and runtime identities and terminal transcripts. An optional `--older-runtime`
path tests rejection against a previously built management-v2 runtime without
the streaming service. These functional diagnostic checks do not qualify the
deferred jailed deployment path.

To include conversion and a named non-root image user, build the builder bundle
and identity fixture, then pass the bundle to the same driver:

```sh
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py --mode identity --output fixtures/oci/identity
uv run --no-project scripts/test_exec_sessions.py \
  --assets fixtures/builder/builder.json \
  --diagnostic-unjailed --report-dir /tmp/cell-exec-oci-evidence
```
