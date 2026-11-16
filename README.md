drwxr-xr-x 1 tin users  634 Oct 30 23:08 agentos/
drwxr-xr-x 1 tin users  390 Oct 30 23:06 agents/
drwxr-xr-x 1 tin users  204 Oct 17 00:53 celld/
drwxr-xr-x 1 tin users  768 Oct 31 19:32 ferron/
drwxr-xr-x 1 tin users  744 Oct 27 03:06 flintlock/
drwxr-xr-x 1 tin users  794 Oct 30 20:05 gvisor/
drwxr-xr-x 1 tin users  642 Oct 17 00:56 kubernetes/
drwxr-xr-x 1 tin users 1.2K Nov  1 08:10 linkerd2/
drwxr-xr-x 1 tin users  586 Oct 19 18:13 nvx/
drwxr-xr-x 1 tin users  506 Oct 19 02:46 oci-spec/
drwxr-xr-x 1 tin users 1.2K Oct 31 07:08 podman/
drwxr-xr-x 1 tin users 1.1K Oct 30 22:51 rivet/
drwxr-xr-x 1 tin users  664 Oct 27 13:03 rust-libp2p/
drwxr-xr-x 1 tin users  484 Oct 17 00:15 sabares/
drwxr-xr-x 1 tin users  828 Oct 17 01:00 SPACE/


# Cell

Cell runs ordinary Linux applications in Firecracker microVMs through one CLI.
It accepts OCI images and supports interactive instances, services, jobs, local
volumes, and SSH control of owned servers. Cluster workers are an experimental
extension.

The installation path below uses explicit diagnostic execution for trusted
applications. Jailed execution (Firecracker's jailer, run as root) and gVisor
for Docker instances pass Cell's acceptance suites in a nested test VM, but
are not yet qualified on a production host: see
[docs/future-work.md](docs/future-work.md).

## Install and start

Use Linux x86-64 with KVM, systemd, and local storage. Install from a native
archive and its checksum. Rust and Nix are development tools, not installed runtime requirements.
Installation requires Python 3.11 or newer.

For an archive built from this source, extract it and install a user service:

```sh
mkdir cell-node
tar -xzf cell-linux-amd64.tar.gz -C cell-node
python3 cell-node/libexec/install.py \
	--archive cell-linux-amd64.tar.gz --sha256 PASTE_ARCHIVE_SHA256 \
	--user --diagnostic-unjailed
export PATH="$HOME/.local/lib/cell/bin:$PATH"
cell up
```

The default state directory is `~/.cell`. The installed CLI reads its socket and
service settings from the installation receipt. `cell up` always operates on the
invoking host, including when a remote context is active.

## Run an application

The service manages guest assets and prepares missing images automatically:

```sh
cell run --rm --egress none alpine:latest -- echo hello
cell run -d --name web --egress none -p 8080:80 nginx:stable
cell ps
cell logs web
cell exec -it web -- sh
cell stop web
cell start web
cell stop web
cell rm web
```

Published ports bind on the execution host and default to loopback. Open
`http://127.0.0.1:8080` while the web application runs.

Deploy the pinned service and job examples from a checkout:

```sh
cell deploy examples/alpha/web.toml
cell deploy examples/alpha/job.toml
cell workload ls
cell workload inspect hello-job
```

Remove the ordinary `web` instance before deploying the service example, which
uses the same port.

## Control an owned server

Install Cell on the server, then save its SSH target. Select the socket used by
that server installation:

```sh
cell context add vps --endpoint ssh://operator@server.example \
	--remote-cell /home/operator/.local/lib/cell/bin/cell \
	--remote-socket /home/operator/.cell/api.sock
cell --context vps run -d --name web --egress none -p 8080:80 nginx:stable
cell --context vps logs web
cell --context vps forward web 8081:80
```

Open `http://127.0.0.1:8081` on the client while forwarding runs. The client needs
OpenSSH and Cell. It needs no local KVM or daemon.

## Development

Use the host Rust toolchain, `nix develop` for Firecracker and guest tools, and `uv`
for Python scripts. The [justfile](justfile) contains
fixture workflows, builds, and acceptance commands. [todo.md](todo.md) tracks the first
alpha. plan.md tracks later capabilities and qualification.
