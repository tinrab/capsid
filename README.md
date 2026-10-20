# Cell

Cell runs ordinary Linux applications in Firecracker microVMs through one CLI.
It accepts OCI images and supports interactive instances, services, jobs, local
volumes, and SSH control of owned servers. Cluster workers are an experimental
extension.

A [tested `0.1.0-alpha.3` candidate](verification/alpha-native.md) is available. Its
105 native checks cover local, SSH, persistent volumes, and two-worker execution.
An independent operator check remains open. See
[the alpha contract](docs/alpha.md) for supported inputs and boundaries, and
[release status](docs/release-status.md) for retained archives and their evidence.
The current installation path uses explicit diagnostic execution for trusted
applications. Hostile-code containment remains unqualified.

## Install and start

Use Linux x86-64 with KVM, systemd, and local storage. Build a native archive using
[the packaging guide](docs/packaging.md), or obtain an identified archive with its
checksum. Rust and Nix are development tools, not installed runtime requirements.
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
invoking host, including when a remote context is active. Retained older archives
require explicit paths as described in [installation](docs/installation.md).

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
`http://127.0.0.1:8080` while the web application runs. See
[image support](docs/images.md) for compatibility limits and
[local networking](docs/networking.md) for port and egress behavior.

Deploy the pinned service and job examples from a checkout:

```sh
cell deploy examples/alpha/web.toml
cell deploy examples/alpha/job.toml
cell workload ls
cell workload inspect hello-job
```

Remove the ordinary `web` instance before deploying the service example, which
uses the same port. The [service guide](docs/workloads.md) and
[job guide](docs/jobs.md) explain inspection, retry, and removal.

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
OpenSSH and Cell. It needs no local KVM or daemon. See
[remote operation](docs/remote.md) for contexts, host SSH, and connection failures.

## Development

Use the host Rust toolchain, `nix develop` for Firecracker and guest tools, and `uv`
for Python scripts. [Development recipes](docs/development.md) contain fixture
workflows, builds, and acceptance commands. [todo.md](todo.md) tracks the first
alpha. [plan.md](plan.md) tracks later capabilities and qualification.
See [removing an installation](docs/uninstall.md) for program and data cleanup.
The [documentation index](docs/README.md) links to detailed contracts and evidence.
