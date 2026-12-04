# Capsid

Capsid runs ordinary Linux applications in Firecracker microVMs through one CLI.
It accepts OCI images and supports interactive instances, services, jobs, local
volumes, and SSH control of owned servers. Cluster workers are an experimental
extension.

The commands below run Capsid with explicit diagnostic execution for trusted
applications. Jailed execution (Firecracker's jailer, run as root) and gVisor
for Docker instances pass Capsid's acceptance suites in a nested test VM, but
are not yet qualified on a production host.

## Build and start

Use Linux x86-64 with KVM and local storage.
Capsid runs from a checkout: the Nix development shell (`nix develop`, or direnv) provides Firecracker, the jailer, the guest kernel, and `mkfs.ext4`, and Rust comes from the host.
Build the CLI and the builder guest assets, then start the daemon in that shell:

```sh
just build --release
just fixtures
target/release/capsid --socket "$XDG_RUNTIME_DIR/capsid/api.sock" daemon \
	--state-dir ~/.capsid --guest-assets fixtures/builder/builder.json \
	--diagnostic-unjailed
```

Point other shells at it with `--socket`, or run it as root without `--socket` and `--state-dir` to use `/run/capsid/api.sock` and `/var/lib/capsid`.
`capsid up [--user] [--unit NAME.service]` starts a systemd unit you wrote for the daemon and waits until it answers.

## Run an application

The service manages guest assets and prepares missing images automatically:

```sh
capsid run --rm --egress none alpine:latest -- echo hello
capsid run -d --name web --egress none -p 8080:80 nginx:stable
capsid ps
capsid logs web
capsid exec -it web -- sh
capsid stop web
capsid start web
capsid stop web
capsid rm web
```

Published ports bind on the execution host and default to loopback. Open
`http://127.0.0.1:8080` while the web application runs.

Deploy the pinned service and job examples from a checkout:

```sh
capsid deploy examples/alpha/web.toml
capsid deploy examples/alpha/job.toml
capsid workload ls
capsid workload inspect hello-job
```

Remove the ordinary `web` instance before deploying the service example, which
uses the same port.

## Call Python functions

The Python SDK in `sdk/python` runs each call of a decorated function in a new microVM.
It drives the `capsid` CLI with `--json`; `capsid.App(name, cli=capsid.Cli(context="vps"))` passes a saved context, though only the local daemon has been tested.

```python
import capsid

app = capsid.App("primes")


@app.function(memory_mib=256)
def count(bound):
    sieve = bytearray([1]) * bound
    sieve[:2] = b"\0\0"
    for number in range(2, int(bound**0.5) + 1):
        if sieve[number]:
            sieve[number * number :: number] = bytes(len(range(number * number, bound, number)))
    return sum(sieve)


if __name__ == "__main__":
    with app.run():
        print(count.remote(1_000_000))
        print(list(count.map([10, 100, 1000], concurrency=3)))
```

`app.run()` pushes the directory that holds the functions as a content-addressed bundle, which each call receives at `/srv/capsid` before its process starts.
Arguments and return values travel as pickles, so the image must run the caller's Python minor version; the default image is `python:<major>.<minor>-slim`.
A remote exception is raised again in the caller with the remote traceback attached.

| Keyword                                                          | Effect                                                                                                                   |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `image`, `packages`                                              | The image, and pip packages installed once into a template that later calls start from; the install needs public egress. |
| `cpus`, `memory_mib`, `writable_mib`, `egress`, `env`, `secrets` | The sandbox's resources, network access, and environment.                                                                |
| `timeout`, `retries`                                             | Stop a call after that many seconds; rerun a failed call in a new sandbox.                                               |
| `warm`                                                           | Keep that many sandboxes booted while `app.run()` is open; a call claims one and destroys it after use.                  |
| `schedule`, `timezone`, `concurrency`                            | `app.deploy()` deploys the function as a job that the controller runs at each cron slot; see below.                      |

`.spawn()` starts a call and returns a handle with `.get()`, `.cancel()`, and `.logs()`.
`.map(inputs, concurrency=N, order=False)` yields results as calls finish instead of in input order.
`capsid.App(name, cluster=True, labels={"pool": "batch"})` runs each call as a job group member on the controller's workers with those labels; the workers fetch the code bundle from the controller.
A cluster function's `packages` template is built on the controller's host, and each worker fetches it the first time it runs one of its calls; cluster functions take no `warm` pools or `secrets` yet.
The examples in `examples/functions` run with `PYTHONPATH=sdk/python`.
Inside a sandbox, the same package reaches the sandbox API: `capsid.identity()`, ledgers, child workloads, and `capsid.result()`, whose bytes the host reads with `capsid result <instance>`.

### Sandboxes

`capsid.Sandbox` is a long-lived microVM that takes many commands and files:

```python
with capsid.Sandbox.create("docker.io/library/python:3.13-slim", lifetime=600) as box:
    box.write("job.py", "print(6 * 7)")
    print(box.exec("python3", "job.py").text)
    server = box.spawn("python3", "-m", "http.server", "8000")
    forks = box.fork(3)
```

`exec` returns a `Process` with `stdout`, `stderr`, and `returncode`; `spawn` starts a command in the background and returns the same object, whose `wait()` collects its output.
`lifetime` stops the sandbox after that many seconds even if the caller dies, and `node=` places it on a cluster worker.
`Sandbox.attach(name)` reopens a sandbox from another process.
`fork(n)` captures the sandbox's memory, processes, and disk and starts `n` new sandboxes from that state, each with its own name and machine ID, while the source keeps running.
A fork keeps processes and files but not open network connections.
A sandbox on a worker is captured on that worker, and its forks start there.

### Web endpoints

```python
@app.web(port=8000, path="/health", replicas=2)
def serve():
    http.server.ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
```

`app.run()` deploys the function as a service with HTTP readiness on `path`, sets `serve.url`, and removes the service when the block exits.
`app.deploy()` keeps it running after the script ends and returns the URLs, and `capsid.App.lookup("site")` finds them from another process.
Endpoints publish a port on the local host; in a `cluster=True` app the replicas run on workers started with `--ingress-endpoint`, and the controller publishes the port and routes to them.
With `children=N`, the endpoint's handlers can call the app's functions with `.remote()` and `.map()`; each call runs as a child job of the replica's sandbox, at most `N` at a time, and a call past that waits for a slot.
Such calls start from the function's image, so functions with `packages` cannot be called this way, and their encoded arguments must fit in the environment.

### Scheduled jobs

```python
@app.function(schedule="0 * * * *", timezone="Europe/Ljubljana", concurrency="skip")
def hourly():
    ...
```

`app.deploy()` deploys the function as a job that runs once at deploy and then at every slot; a leading seconds field is allowed.
`concurrency` decides what a slot does while the last run is still going: `skip` it, `queue` one run after it, or `replace` the running one.
Slots missed while no controller ran start one run, not one per slot, and `capsid workload retry <name>` starts a run at once.

## Control an owned server

Install Capsid on the server, then save its SSH target. Select the socket used by
that server installation:

```sh
capsid context add vps --endpoint ssh://operator@server.example \
	--remote-capsid /home/operator/.local/lib/capsid/bin/capsid \
	--remote-socket /home/operator/.capsid/api.sock
capsid --context vps run -d --name web --egress none -p 8080:80 nginx:stable
capsid --context vps logs web
capsid --context vps forward web 8081:80
```

Open `http://127.0.0.1:8081` on the client while forwarding runs. The client needs
OpenSSH and Capsid. It needs no local KVM or daemon.

## Crates

### Shared definitions

- [capsid-protocol](./capsid-protocol): Versioned, size-bounded messages between the Capsid host and its guest agent.
- [capsid-model](./capsid-model): The types Capsid's CLI, host, and manifests share: IDs, instance specs, lifecycle states, API messages, and their validation.
- [capsid-oci-spec](./capsid-oci-spec): OCI image and distribution data models, with validation.
- [capsid-image](./capsid-image): OCI image selection and validation, shared by the Capsid host and its image builder.
- [capsid-registry](./capsid-registry): A read-only OCI registry client for Capsid, anonymous or with credentials.
- [capsid-file](./capsid-file): Bounded file snapshots and descriptor-rooted publication behind capsid cp.
- [capsid-raft](./capsid-raft): A replicated command log on openraft and SQLite, for Capsid controllers.
- [capsid-p2p](./capsid-p2p): Peer networking between Capsid hosts over libp2p, with relays for hosts behind firewalls.
- [capsid-relay](./capsid-relay): Thread-based TCP relays and the connection pool that carry forwarded streams over Capsid guest channels.

### Guest programs

- [capsid-guest](./capsid-guest): Support code that the Capsid guest programs share.
- [capsid-agent](./capsid-agent): The init process and application supervisor that runs as PID 1 in every Capsid guest.
- [capsid-builder](./capsid-builder): The guest program that unpacks OCI images into root filesystem disks for Capsid.
- [capsid-workspace](./capsid-workspace): The guest service behind Capsid's shared workspaces, with storage quotas and confined SFTP sessions.

### Host primitives

- [capsid-host](./capsid-host): Host primitives that the Capsid crates share: files, the state layout, processes, deadlines, and stream relays.
- [capsid-identity](./capsid-identity): Cluster identity for Capsid: the certificate authority, member certificates, scoped grants, and TLS configurations.
- [capsid-runtime](./capsid-runtime): Instance runtimes for Capsid: Firecracker microVMs, and Docker containers under runc or gVisor.
- [capsid-task](./capsid-task): The command line of Capsid's internal helper tasks, with which the binary re-executes itself.
- [capsid-client](./capsid-client): The HTTP client for the Capsid daemon API, over its Unix socket, HTTPS, or SSH.
- [capsid-egress](./capsid-egress): Guest egress for Capsid: access policies, grants, the egress gateway, and its DNS resolver.

### Storage and errors

- [capsid-database](./capsid-database): The SQLite plumbing that Capsid's databases share: errors, schema migrations, records, and transactions.
- [capsid-placement](./capsid-placement): Placement for Capsid: node capacity, memory and disk reservations, and the choice of a worker.
- [capsid-authority](./capsid-authority): The Capsid controller's SQLite database, replicated between controllers over Raft.
- [capsid-image-catalog](./capsid-image-catalog): Capsid's image databases: prepared images, their names, and the journals of pulls and prunes.
- [capsid-worker-journal](./capsid-worker-journal): A Capsid worker's journal: its membership, the attempts it runs and their history, and deliveries from controllers.
- [capsid-store](./capsid-store): The Capsid controller's records over its replicated authority, with request receipts and the recovery database.
- [capsid-error](./capsid-error): The error type of the Capsid host crates, with its categories and conversions.
- [capsid-fault](./capsid-fault): Fault-injection points for Capsid's acceptance suites.

### Node runtime

- [capsid-attempt](./capsid-attempt): The records of one Capsid instance attempt that the worker and the VM supervisor share.
- [capsid-artifact](./capsid-artifact): The content-addressed artifact cache of a Capsid host, and the prepared images stored in it.
- [capsid-bundle](./capsid-bundle): Content-addressed code bundles that Capsid stages into guests before launch.
- [capsid-disk](./capsid-disk): Instance and volume disks for Capsid: claims, leases, backing files, and the ext4 formatter.
- [capsid-network](./capsid-network): Guest networking for Capsid on Linux: network namespaces, uplinks, and nftables egress and protection rules.
- [capsid-publication](./capsid-publication): Published ports for Capsid: the host listeners and the HTTP and TCP forwarders into guests.
- [capsid-checkpoint](./capsid-checkpoint): Capture and restore of Firecracker VM state for Capsid checkpoints.
- [capsid-transfer](./capsid-transfer): Extent staging for moving Capsid disk images between hosts, and the checkpoint transfers built on it.
- [capsid-template](./capsid-template): Instance templates for Capsid: capturing disks as templates, copying them, and moving them between hosts.
- [capsid-volume](./capsid-volume): Named volumes for Capsid: provisioning, backups, and moves between hosts.
- [capsid-supervisor](./capsid-supervisor): Capsid's VM supervisor: the process that boots one instance attempt, monitors it, and handles its boot snapshot.
- [capsid-preparation](./capsid-preparation): Capsid's image pipeline: registry pulls, the builder VM that turns layers into disks, and cache pruning.

### Cluster

- [capsid-cluster-protocol](./capsid-cluster-protocol): The wire protocol between Capsid nodes: the route table, requests, enrollment, and session messages.
- [capsid-membership](./capsid-membership): A Capsid node's membership in a cluster: enrollment, certificate renewal and recovery, and the libp2p runtime.
- [capsid-cluster-registry](./capsid-cluster-registry): The Capsid controller's record of cluster members, their certificates, sessions, and relays.
- [capsid-egress-authority](./capsid-egress-authority): The egress authority each Capsid worker runs, which forwards its gateway's requests to the controller.
- [capsid-attachment](./capsid-attachment): Capsid's attachment broker, which connects a client to a process, port, or workspace on any worker.
- [capsid-proxy](./capsid-proxy): Capsid's service proxies: the routes a controller assigns, the proxy and relay runtimes, and connections to guest ports.

### Worker and controllers

- [capsid-worker](./capsid-worker): A Capsid worker: admission against host capacity, launch through VM supervisors, reconciliation, and file management.
- [capsid-controller](./capsid-controller): The request framework of Capsid's control actor, without domain logic.
- [capsid-recovery](./capsid-recovery): Checks a Capsid node's state after a restart and inventories what a lost worker left behind.
- [capsid-job](./capsid-job): Capsid jobs, job groups, and function runs, with the controllers that place and finish them.
- [capsid-relocation](./capsid-relocation): Moving Capsid sandboxes between workers: checkpoints, automatic restarts, sandbox moves, and templates.
- [capsid-workload](./capsid-workload): Capsid workloads and sandbox pools: revisions, rolling updates, autoscaling, and service publication.
- [capsid-workspace-host](./capsid-workspace-host): The host side of Capsid's shared workspaces: storage, mounts, data streams, and their gateway.
- [capsid-guest-gateway](./capsid-guest-gateway): The host side of calls a Capsid guest makes: child sandboxes, brokered attachments, and the gateway.
- [capsid-cluster](./capsid-cluster): Capsid's cluster services: the controller's server for members and the agent each enrolled worker runs.
- [capsid-api](./capsid-api): The Capsid daemon's HTTP API, on its Unix socket and its TLS network listener.

### Binaries

- [capsid-daemon](./capsid-daemon): The Capsid host service: the daemon, the control actor's periodic work, helper processes, and doctor checks.
- [capsid](./capsid): Run Linux applications in Firecracker microVMs or Docker containers from one command line.

## Development

Use the host Rust toolchain, `nix develop` for Firecracker and guest tools, and `uv`
for Python scripts. The [justfile](justfile) contains fixture workflows, builds, and
acceptance commands.
