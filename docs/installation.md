# Install and upgrade a native node

The native archive includes `libexec/install.py` and its verifier. Installation
needs Python 3.11 or newer and systemd. The installed runtime needs neither
Python, Rust, Nix, nor a checkout. See [packaging](packaging.md) to build an
archive and obtain its SHA-256.

The currently qualified service mode is an explicit diagnostic user service.
It uses the existing user manager and KVM access. Jailed-system qualification
remains deferred.

For retained development artifacts, [local release status](release-status.md)
lists the archive with completed diagnostic checks and its exact hash. The
installer's integrity checks do not replace runtime qualification.

## Install a user service

For an archive built from the current source, transfer the archive and its trusted
SHA-256, then extract it into a new directory. Preview the unit with:

```sh
mkdir cell-node
tar -xzf cell-linux-amd64.tar.gz -C cell-node
python3 cell-node/libexec/install.py \
	--archive cell-linux-amd64.tar.gz --sha256 PASTE_BUILD_SHA256 \
	--user --diagnostic-unjailed --print-unit
```

Repeat without `--print-unit` to install and activate the service. Defaults are
`~/.local/lib/cell` for releases, `~/.cell` for state, `~/.cell/api.sock` for the
socket, and `cell.service` for the user unit. Diagnostic execution must always
be explicit. The installer never elevates privileges.

```sh
export PATH="$HOME/.local/lib/cell/bin:$PATH"
cell up
cell run --rm --egress none --memory-mib 128 --writable-mib 32 alpine:latest -- echo hello
```

The installed CLI reads `installation.json` beside its release directory to select
the local socket and service. It uses that release's guest assets and bundled tools.
A saved remote context still selects the remote daemon for ordinary API commands.
`cell up` always selects the invoking host's installation and ignores the active
remote context. Use `cell context use local` to return ordinary commands to local
execution. An explicit `--socket` overrides the discovered local endpoint.

`up` checks the selected service manager and reports the socket when ready. A
healthy service is retained. Before starting an inactive managed service, it checks
host prerequisites and guest bundle compatibility. Diagnostic startup does not
require the deferred jailed-system checks. Errors identify prerequisite failures
or provide a command for the selected service journal. Missing installation yields
an installation command instead of attempting privilege escalation.

### Custom paths and existing archives

Override `--prefix`, `--state-dir`, `--socket`, and `--unit` when needed. Keep state
paths short enough for Unix sockets. Retained historical archives require explicit
paths and do not include the new defaults or CLI discovery. For example:

```sh
cell_prefix="$HOME/.local/lib/cell"
cell_state="$HOME/.cell"
python3 cell-node/libexec/install.py \
	--archive cell-linux-amd64.tar.gz --sha256 PASTE_BUILD_SHA256 \
	--user --diagnostic-unjailed --prefix "$cell_prefix" \
	--state-dir "$cell_state" --socket "$cell_state/api.sock"
```

The installer verifies a private staged archive, checks every payload file, and
publishes it under `releases/ARCHIVE_SHA256`. An advisory lock serializes installers
for the same prefix. Repeating an equivalent installation preserves state and
retains the healthy controller PID. Selection metadata and service links remain
recoverable across interruption. `--stage-only` avoids systemd changes, and
`--runtime` links the unit for the current manager lifetime.

The current installed CLI discovers custom controller settings too. An independent
development CLI can start an existing service using explicit inputs:

```sh
cell --socket "$cell_state/api.sock" up --user --unit cell.service
```

`--system` explicitly selects the system manager. Changing the installed manager or
unit requires an explicit socket so `up` cannot mistake the original daemon for
the overridden service. Explicit service activation resets a previous failure and
its start-rate counter. It retains automatic restart limits.

A user service follows its user manager's lifetime. An always-on server needs
a manager that survives the last login ending. The installer does not change
login policy. Systemd's [lingering documentation](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html#enable-linger%20%5BUSER%E2%80%A6%5D)
describes configuring that lifetime. Installed workers now have
[isolated worker-kernel reboot acceptance](../verification/worker-installation.md).
Controller boot and last-session logout acceptance remain separate.

See [removing an installation](uninstall.md) to distinguish program removal from
workload data deletion.

## Configure a controller encryption key

The installer accepts `--secret-key-file` when the archive declares
`managed_secret_service_version = 1`. The current alpha candidate declares that
capability. Historical archives listed in [release status](release-status.md)
predate it and cannot install a key-configured service. The candidate's ordinary
application acceptance uses a keyless service. Existing source key-service checks
and encrypted-backup durability retain their own qualification scope.

For a new controller installation, create the key explicitly with the current
CLI as described in [secret management](secrets.md), then add the option to the
installer command:

```sh
--secret-key-file "$HOME/.config/cell/keys/host.key"
```

The key must be a private, owned, 32-byte regular file with one link, in an
owned directory that others cannot write. Its canonical path must be outside
both node state and the installation prefix. The installer validates metadata
without reading or copying key bytes. The unit and installation record contain
only the path. The controller loads and authenticates the key at startup.

Repeat the same key option on upgrades and retries. Adding, removing, or changing
the path on an existing installation is refused as a configuration change;
controller key reconfiguration and rotation are not implemented. The option is
refused for worker services, which fetch authorized launch values from the
controller instead of receiving its host encryption key.

The generated user unit has source-level acceptance with a real daemon and
systemd, including restart and quoted key paths. See
[the verification scope](../verification/managed-secrets.md#service-key-configuration).
These key-service checks do not qualify encrypted backup durability or service-key
reconfiguration. The [ordinary candidate upgrade](../verification/alpha-native.md)
uses a keyless service.

## Install an enrolled worker service

Use a current archive declaring worker-service support. Extract and verify it
as above. On the controller, issue a worker enrollment file with
`cell cluster token --output worker.json`, then transfer that private file to
the worker machine. Choose worker paths independently from controller state:

```sh
worker_prefix="$HOME/.local/lib/cell-worker"
worker_state="$HOME/.cell-worker"
cell-node/bin/cell-node node join \
	--state-dir "$worker_state" --enrollment-file worker.json
python3 cell-node/libexec/install.py \
	--archive cell-linux-amd64.tar.gz --sha256 "$cell_sha" \
	--role worker --user --diagnostic-unjailed \
	--prefix "$worker_prefix" --state-dir "$worker_state"
```

Stop any foreground agent using this state before installation. Worker
installation requires existing private worker-role enrollment and rejects
controller state. It does not create another controller or API socket.
The default worker unit is `cell-worker.service`; `--unit` selects a separate
name. Use the same role, paths, and unit on subsequent installer invocations.

The persistent user unit starts with its user manager after boot. For an
always-on worker, arrange lingering separately. The installer preserves
worker identity and does not change login policy. `--runtime` deliberately
limits activation to the current manager lifetime.

Installation checks the agent's executable, PID, start ticks, kernel boot ID,
and saved local state. Activation confirms the local service, while controller
connectivity remains visible through:

```sh
"$worker_prefix/bin/cell" node status --state-dir "$worker_state"
systemctl --user status cell-worker.service
```

Use `cell cluster nodes` on the controller to inspect current availability.
`cell up` retains its controller behavior. Restarting the worker service keeps
its application VMs running. Stop workloads through the controller before
taking a worker out of service.

Persist placement labels and a direct ingress listener by adding these options
to worker installation:

```sh
--label pool=compute --label region=eu --ingress-endpoint 10.0.0.12:9444
```

Choose a private address assigned to the worker and reachable from its
publishers or relays. The worker binds and advertises that exact address.
Loopback addresses suit local tests. Wildcard, public, link-local, and DNS
addresses are rejected. Labels support up to 32 distinct nonempty `KEY=VALUE`
pairs; keys are at most 63 ASCII bytes, and values are at most 127 UTF-8 bytes
with no control characters. Keys use letters, digits, `.`, `_`, `-`, and `/`.

To change an installed worker, repeat installation with the complete desired
profile and `--reconfigure`:

```sh
python3 "$worker_prefix/current/libexec/install.py" \
	--archive cell-linux-amd64.tar.gz --sha256 "$cell_sha" \
	--role worker --user --diagnostic-unjailed \
	--prefix "$worker_prefix" --state-dir "$worker_state" \
	--label pool=compute --label region=eu \
	--ingress-endpoint 10.0.0.12:9445 --reconfigure
```

Omitted labels and ingress settings are removed. The unit, manager scope,
state, paths, and role stay fixed. Configuration changes restart the agent;
application VMs keep running, while existing client connections may need to
reconnect. Equivalent label order and canonical ingress addresses do not cause
a redundant restart.

Retry an interrupted change with its recorded target settings. If activation
fails, repeat `--reconfigure` with the exact previous profile to roll back.
A different third profile is refused until the pending change finishes or
returns to its previous configuration. No metadata editing is required.

Earlier archives without worker-service or worker-configuration support are
refused before changing selection or the running worker. See
[worker installation qualification](../verification/worker-installation.md) and
[configuration and recovery qualification](../verification/worker-configuration.md).

## Upgrade

Keep the same prefix, service name, manager scope, host-tool path, state path,
and socket. Select the new archive and its expected SHA-256:

```sh
python3 "$cell_prefix/current/libexec/install.py" \
	--archive cell-linux-amd64-new.tar.gz --sha256 NEW_BUILD_SHA256 \
	--user --diagnostic-unjailed --prefix "$cell_prefix" \
	--state-dir "$cell_state" --socket "$cell_state/api.sock"
```

Each release keeps its original executable, VM tools, guest artifacts, and CA
files. The service starts through an immutable release path. Running
supervisors and publishers retain their previous paths; later VM starts use
the new controller's release. No old release is automatically removed.

The diagnostic controller unit uses `KillMode=process` so restarting that unit
does not terminate worker-owned execution. Stop and remove workloads through
Cell before taking the node out of service. Systemd documents the distinction
between stopping a main process and stopping its whole cgroup in
[process killing configuration](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html#KillMode=).
This mode does not establish cgroup containment.

Interrupted installation can be retried with the same arguments. The installer
discards abandoned staging directories, keeps verified published releases, and
reconciles selection, links, and service activation. It checks the controller's
command line against the selected release, systemd's main PID, the Unix socket
peer PID and UID, and API health. A healthy controller started by `up` or the
service manager is adopted without a redundant restart. The persisted
activation receipt also records the confirmed systemd invocation ID.

Unknown executables, modified unit files, foreign units, unmanaged drop-ins,
and a changed installation configuration fail before selection changes. Files
inside installed releases remain under checksum verification. The Python
helper disables bytecode writes so using it cannot add cache files to its own
release.

Before changing selection or restarting the service, the installer checks the
controller and worker database versions against the selected release's
`state_versions`. The check reads committed SQLite WAL state. A newer database,
an unreadable database, or a database symlink prevents selection. Version zero
remains available for the controller to resume interrupted initialization.

`cell version --json` reports the executable's supported state versions. The
packager records those values from the actual executable. An older archive
without that declaration supports a cold install into empty state and an
equivalent replay of an already healthy installation. Selecting it against an
existing database otherwise fails before stopping the controller.

Installer compatibility checks do not restore data or roll back schemas. The
[separate cold-restore workflow](backup.md) now has [real-KVM verification](../verification/cold-restore.md)
with a durable startup fence and matching private and volume data. Earlier
package checks retain their identities in [native release refresh](../verification/native-release-refresh.md).

## Other deployment modes

Without `--user`, the installer selects the system manager and requires root
for changes. It defaults to `/opt/cell`, `/var/lib/cell`, and
`/run/cell/api.sock`. It does not fall back to diagnostic mode. Its system-service
and jailed execution paths have not completed acceptance.

To control an installed server remotely, configure an [SSH context](remote.md)
with the absolute installed `bin/cell` path and daemon socket. The
[isolated VM SSH exercise](../verification/remote-node-vm.md) qualifies separate
kernels on shared hardware. Physical-host qualification remains open.

See [installation acceptance](../verification/installation.md) for the real service,
upgrade, interruption, and cleanup evidence.
