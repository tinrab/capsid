# SSH contexts and local forwarding

Install Cell and start its daemon on the server. The SSH login must already
have access to its protected daemon socket. Context creation does not connect,
install software, change SSH configuration, or elevate privileges.
The [native node package](packaging.md) supplies the executable and guest
artifacts. Its [acceptance record](../verification/packaging.md) covers execution
without Nix or a checkout. [Native installation](installation.md) now has
[real user-service acceptance](../verification/installation.md). The complete
separate-machine workflow remains open.

The [installed-node acceptance driver](../verification/remote-installation.md)
can transfer and activate a native archive over SSH, then exercise deployment,
copy, forwarding, reconnection, controller restart, updates, and cleanup.
Its current fixture separates client files and KVM access on one host. The
production mode requires distinct client and server identities.

```sh
cell context add vps --endpoint ssh://operator@server.example
cell --context vps ps
cell --context vps run --name web -d -p 8080:80 nginx:stable
cell --context vps logs web
cell --context vps exec -it web -- sh
cell --context vps cp ./settings.json web:/app/settings.json
cell --context vps cp web:/app/result.json ./result.json
```

The invoking machine needs the Cell executable and system OpenSSH client.
Running API commands does not require local KVM, Firecracker, guest bundles,
or a local daemon. The server still needs the existing host prerequisites.
The current CLI build target remains Linux x86-64; this change does not qualify
macOS or Windows clients.

## Save and select a target

```sh
cell context ls
cell context inspect vps
cell context use vps
cell ps
cell context use local
cell context rm vps
```

The initial context is `local`. The current installed CLI discovers its controller
socket from `installation.json`. A development or standalone CLI defaults to
`/run/cell/api.sock`. `--context NAME`
overrides the saved default without changing it. `--socket PATH` explicitly
selects that local Unix endpoint and bypasses saved configuration. It cannot
be combined with `--context`.

A failed connection never changes the target. Remote commands identify their
context on stderr, including when stdout contains JSON or application output.
Errors also include the context. A saved context cannot be overwritten with
a different endpoint, and an active context cannot be removed. Select another
context and remove the old entry before replacing it.

Save another local socket with:

```sh
cell context add development --endpoint unix:///tmp/cell-development/api.sock
```

Contexts live in `$XDG_CONFIG_HOME/cell/contexts.json`, or
`$HOME/.config/cell/contexts.json` when XDG configuration is unset. Set
`CELL_CONFIG_DIR` to an absolute directory to select a separate configuration
store. Writes use a process lock, atomic replacement, and file and directory
sync. New configuration files have mode 0600. Invalid configuration fails
explicitly; it does not become a local default.

Host installation, `daemon`, `up`, and `doctor` operate on the invoking host.
They reject an explicit `--context`. Supervisor, image-builder, volume-helper,
and transport entry points also operate locally and ignore saved contexts.
This keeps a server from following a user's saved remote target during its
own startup. To check the server host, use a host SSH command instead.

## OpenSSH and the remote helper

An SSH endpoint has the form `ssh://[user@]host[:port]`. OpenSSH host aliases,
identity selection, jump hosts, and host-key checks use the operator's normal
SSH configuration. Passwords, URL paths, queries, and fragments are rejected.
Cell does not store SSH keys or passwords or disable host-key verification.

For a different daemon socket, executable, or invoking-machine SSH config:

```sh
cell context add staging --endpoint ssh://staging-alias \
  --remote-socket /run/user/1000/cell/api.sock \
  --remote-cell /opt/cell/bin/cell \
  --ssh-config /home/operator/.ssh/staging.conf
```

The remote executable must support the fixed `transport` helper. Each API
connection executes that helper with the selected server socket. The helper
relays stdin and stdout to the Unix socket, preserving half-close and bounded
streaming. Protocol 1 carries data in frames of at most 16 KiB and sends explicit
EOF frames independently in each direction. Ordinary process-pipe shutdown
does not provide those half-close semantics. The fixed command selects the
protocol explicitly; incompatible helpers fail instead of guessing.
Application commands, environment values, file contents, and image
inputs remain API data. They do not become remote shell arguments.

Transport sessions disable SSH PTYs, agent forwarding, X11 forwarding, and
configured SSH port forwards. The guest PTY for `exec -it` still works through
Cell's attachment protocol. A private control socket shares SSH authentication
within one CLI invocation. Its master expires after five idle seconds. Separate
CLI invocations have separate control paths, so a new invocation verifies the
server key rather than borrowing an older CLI's authenticated connection.
These options use maintained [OpenSSH connection sharing](https://man.openbsd.org/ssh_config#ControlMaster).

Authentication failures and denied socket access are errors. OpenSSH prints
its authentication diagnostics, while the helper identifies a denied or missing
server socket. Reconnect with the same Cell request ID after an uncertain
mutation response. SSH disconnection does not cancel an accepted workload or
authorize a second execution. Interactive exec uses its existing request ID and
output-offset rules to reattach.

## Server publication and laptop forwarding

`cell --context vps run -p 8080:80 ...` binds port 8080 on the server. It uses
the existing loopback default. It does not bind that port on the laptop.

To open a laptop listener explicitly:

```sh
cell --context vps forward web 8081:80
```

The command binds laptop `127.0.0.1:8081` and forwards each accepted TCP
connection through the selected daemon to guest loopback port 80. Use local
port 0 to select an available port and read the assigned address on stderr.
Ctrl-C or termination closes the listener and its attachments. It leaves the
instance running.

The instance must be running and ready, and the guest port must already have
been declared by a TCP publication when the instance was created. The first
delivery does not add arbitrary guest ports after boot. Both the client and
daemon validate this restriction. There is no arbitrary server hostname or
host-port destination. Connections use an attempt-checked guest handshake.

The listener pins the instance UUID selected at startup. A later instance with
the same name cannot receive its traffic. A retained start of the same instance
can accept new connections after it becomes ready. VM replacement, controller
loss, and SSH loss may break existing attachment streams. Connections are not
replayed; a later connection still selects the same context and instance UUID.
This command does not follow a declarative service's replacement instance.
Use its existing service-owned publication for that behavior.

The CLI admits at most 16 concurrent connections. The daemon's existing bounded
attachment pool and guest forwarding limits also apply. Port forwarding uses
the `tcp_attachment_version = 1` HTTP capability and `cell-tcp-v1` upgrade.
It does not change guest image formats or persistent controller state.

## Host shells and guest shells

```sh
cell ssh operator@server.example
cell --context vps ssh
cell --context vps ssh -- cell doctor --json
cell --context vps exec -it web -- sh
```

The first three commands use host SSH with the login's host credentials and
terminal. An explicit SSH destination works without a Cell daemon or saved
context. The last command executes inside the application VM and does not
require `sshd` in the image. Host SSH preserves the system client's ordinary
command and terminal behavior.

Images, names, instances, volumes, and workload declarations belong to the
selected server. Image import and file-copy paths refer to the invoking
machine; their verified bytes cross the API. This is remote operation of one
standalone node. Cluster enrollment, placement, packaged workers, and reverse
tunnel relays remain separate work.
