<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/logo-text-light.svg">
    <source media="(prefers-color-scheme: light)" srcset="./assets/logo-text-dark.svg">
    <img height="200" src="./assets/logo-text.svg" alt="Capsid">
  </picture>
</p>

<p align="center">
    Universal workload orchestrator.
</p>

<div align="center">
🚧 WORK IN PROGRESS 🚧
</div>

<p align="center">
    <a href="https://capsid.rabzelj.com/docs">Documentation</a>
</p>

Capsid runs services, jobs, functions, databases, and sandboxes for AI agents, on one server or a cluster.

Programs start from OCI images and run in Firecracker microVMs, or in gVisor or Docker if you prefer.
A running VM can be saved with its memory, forked, put to sleep, and moved to another host.

Storage, networking, secrets, and access control are built in.
Projects nest, each with its own quotas and permissions, so you can build a platform on Capsid and let your customers run their code on it.

## Install

You need x86-64 Linux 6.1 or later with KVM and systemd.
There are no published releases yet, so build one with [Rust](https://rustup.rs/) and [Nix](https://nixos.org/download/):

```sh
git clone https://github.com/tinrab/capsid
cd capsid
rustup target add x86_64-unknown-linux-musl
nix develop --command just release
```

Install it on the server:

```sh
tar --zstd -xf dist/capsid-VERSION-x86_64-linux.tar.zst
sudo capsid-VERSION/bin/capsid install
```

## Usage

Run the commands as root.

```sh
# Run a command in a VM
capsid run --rm docker.io/library/alpine:3.22 -- echo hello

# Start a sandbox and open a shell in it
capsid run -d --name box docker.io/library/python:3.13-slim -- sleep infinity
capsid exec -it box -- bash

# Save it with its memory, and start three copies
capsid checkpoint create box --name ready --keep-running
capsid checkpoint fork ready --name idea --count 3
```

Services are described in a file:

```toml
# web.toml
name = "web"
kind = "service"
image = "docker.io/library/nginx:1.29-alpine"
replicas = 2
published_ports = ["8080:80"]

[resources]
vcpus = 1
memory_mib = 256

[readiness]
kind = "http"
port = 80
path = "/"
```

```sh
capsid deploy web.toml
curl http://127.0.0.1:8080
```

## Cluster

```toml
# cluster.toml
name = "prod"

[[host]]
name = "c1"
ssh = "root@203.0.113.10"
address = "10.0.0.10"
role = "controller"

[[host]]
name = "w1"
ssh = "root@203.0.113.21"
address = "10.0.0.21"
role = "worker"
```

This installs Capsid on every host over SSH and joins them:

```sh
capsid cluster up cluster.toml --release dist/capsid-VERSION-x86_64-linux.tar.zst
```
