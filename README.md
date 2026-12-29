<p align="center">
    <picture>
        <source media="(prefers-color-scheme: dark)" srcset="assets/logo-text-light.svg">
        <source media="(prefers-color-scheme: light)" srcset="assets/logo-text-dark.svg">
        <img src="assets/logo-text-dark.svg" alt="Capsid" width="480">
    </picture>
</p>

<h2 align="center">
    Universal workload orchestrator
</h2>

<p align="center">
    <a href="https://crates.io/crates/capsid"><img alt="Version on crates.io" src="https://img.shields.io/crates/v/capsid?style=flat-square&label=crates.io&labelColor=171717&color=525252"></a>
    <a href="https://www.npmjs.com/package/@capsidjs/sdk"><img alt="Version on npm" src="https://img.shields.io/npm/v/%40capsidjs%2Fsdk?style=flat-square&label=npm&labelColor=171717&color=525252"></a>
    <a href="rust-toolchain.toml"><img alt="Rust version" src="https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ftinrab%2Fcapsid%2Fmain%2Frust-toolchain.toml&query=%24.toolchain.channel&style=flat-square&label=rust&labelColor=171717&color=525252"></a>
    <a href="LICENSE"><img alt="Apache 2.0 license" src="https://img.shields.io/badge/license-Apache--2.0-525252?style=flat-square&labelColor=171717"></a>
    <img alt="Status: alpha" src="https://img.shields.io/badge/status-alpha-b45309?style=flat-square&labelColor=171717">
</p>

<p align="center">
    <a href="https://capsid.rabzelj.com/docs">Documentation</a> / <a href="#getting-started">Getting started</a> / <a href="examples">Examples</a> / <a href="CONTRIBUTING.md">Contributing</a>
</p>

Capsid runs sandboxes, services, jobs, functions, and databases, on one server or a cluster.

Give an AI agent a computer of its own, or a browser that it drives while you watch.
Render Blender scenes on many servers at once, test code on GPUs that your machine doesn't have, crawl websites with a swarm of browsers, or build your own database.

Programs start from OCI images and run in Firecracker microVMs, or in gVisor or Docker if you prefer.
A running VM can be saved with its memory, forked, put to sleep, and moved to another host.

Storage, networking, secrets, and access control are built in.
Projects nest, each with its own quotas and permissions, so you can build a platform on Capsid and let your customers run their code on it.

## Getting started

### Install

On a server with x86-64 Linux 6.1 or later, KVM, and systemd:

```sh
curl -fsSL https://capsid.rabzelj.com/install.sh | sudo sh
```

Without `sudo`, this installs only the `capsid` command, for working with servers from your own machine.

### Run a sandbox

Run the commands on the server, as root:

```sh
# Run a command in a VM
capsid run --rm docker.io/library/alpine:3.22 -- echo hello

# Start a sandbox and open a shell in it
capsid run -d --name box docker.io/library/python:3.13-slim -- sleep infinity
capsid exec -it box -- bash

# Start three copies of it, with its memory and running programs
capsid fork box --name idea --count 3

# Put it to sleep, and wake it with the next command
capsid sleep box
capsid exec box -- python3 -V
```

Programs can do the same with the SDKs for [Python](sdk/python) and [TypeScript](sdk/typescript).

### Deploy a service

Describe the service in a file:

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

Change the file and deploy it again, and Capsid replaces one replica at a time while the other keeps answering.

### Connect an agent

`capsid mcp` gives a coding agent sandboxes (browsers, Blender, desktop apps, builds, tests, etc.) and checkpoints as MCP tools.
Add it to `.mcp.json`:

```json
{
    "mcpServers": {
        "capsid": {
            "command": "capsid",
            "args": ["mcp"],
            "env": { "CAPSID_CREDENTIALS": "/path/to/assistant.json" }
        }
    }
}
```

`capsid token create` writes the credentials file, and its token reaches one project and nothing else.

### Set up a cluster

List the hosts in a file:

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
capsid cluster up cluster.toml --release capsid-VERSION-x86_64-linux.tar.gz
```

## Contributing

Bug reports, ideas, and pull requests are welcome.
[CONTRIBUTING.md](CONTRIBUTING.md) explains how to build Capsid, test a change, and find your way around the code.

## License

Capsid is licensed under the [Apache License 2.0](LICENSE).
