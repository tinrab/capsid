# Future work

Work that cannot be done or verified on the development machine, because it
needs root, a different host configuration, or an outside account. Each item
says what is already built, what to run, and what is still missing. The code
paths exist where noted and were written on the assumption that the host side
works; they have not run against it.

## gVisor with the required runtime flags

Needs root: the flags live in the Docker daemon configuration.

Add `--host-uds=all` and `--overlay2=none` to the `runtimeArgs` of `runsc`,
`runsc-kvm`, and `runsc-nvidia` (see the NixOS snippet in
[todo.md](../todo.md#host-prerequisites-you)). Without `--host-uds=all`, Cell's
channel cannot cross gVisor; without `--overlay2=none`, files written to an
instance's root filesystem vanish on stop and start. gVisor offers no way to
set either per container except `--allow-flag-override`, a debugging flag.

Then:

1. `cell doctor --docker-socket /var/run/docker.sock --gvisor-runtime runsc
   --gvisor-gpu-runtime runsc-nvidia` passes both gVisor checks.
2. A daemon or worker started with `--gvisor-runtime runsc` reports the
   `gvisor` capability: its startup probe passed.
3. The acceptance runs pass with `--isolation gvisor`:
   - `just test-docker --isolation gvisor` (16 checks)
   - `just test-guest-protocol --runtime docker --isolation gvisor`, local and
     `--enrolled`
   - `just test-restricted-network --vm --broker --runtime docker --isolation
     gvisor`
   - `just test-crawler-swarm --runtime docker --isolation gvisor
     --kill-worker`, local and `--enrolled`
   - `just test-gvisor` (the containment checks)
4. Each again with `--gvisor-runtime runsc-kvm`, and pick the default platform
   from startup time and throughput.

Expect to fix agent behavior that differs under gVisor; nothing has run there
through Cell yet. Likely spots: `/proc` details the agent reads, PTYs for
interactive sessions, the tmpfs at `/run/cell`, stop signals, and the
anonymous volume for agent state. Also check recovery: adoption after a
daemon restart and the kill of a container whose supervisor died, given that
Docker reports the gVisor sandbox process as the container's PID.

Measure the gVisor supervisor overhead through Cell under load and replace the
96 MiB admission figure (`GVISOR_SUPERVISOR_MEMORY_MIB` in `domain.rs`) if
needed. Plain `docker run` shows about 45 MiB more than `runc` for an idle
container.

## GPUs under gVisor

Needs the gVisor flags above, plus a driver pin that matches the host.

Built: `--gvisor-gpu-runtime`, its startup probe (attaches one GPU; the agent
checks for `/dev/nvidiactl`), `Capability::GvisorGpus`, and the doctor check
that compares a pinned `--nvproxy-driver-version` with the host driver.

On the development machine the `runsc-nvidia` runtime pins driver 615.71.09,
but the host runs 615.78.08. `nvidia-smi -L` still works, but CUDA may not;
update the pin or drop it so gVisor detects the version.

Then run `just test-docker --gpu --isolation gvisor` (18 checks), and add a
small CUDA program to the GPU checks.

## Direct networking for Docker

Needs a root worker, as Firecracker's jailed mode does.

Docker instances reach the internet only through the egress proxy, so traffic
that ignores proxy variables (raw TCP, UDP) does not get out, and private
networks and brokered egress are refused on Docker. A root worker can move a
veth end from the attempt's network namespace into the container's namespace
after the container starts, and the agent can configure it as it configures a
VM's interface (`cell-agent boot-network`). Cell's node firewall then covers
all of the container's traffic, as for a VM. Under gVisor, the sandbox's
network stack uses that interface, which needs its own check (`--network`
modes of runsc). Brokered egress can follow as public egress plus broker
routes.

## User namespaces for Docker

Needs root: `userns-remap` is a Docker daemon setting.

With remapping, container root is not host root. Check that the channel
sockets, the agent bind mount, named volumes, and the GPU device nodes still
work with remapped IDs. gVisor gives most of the same protection without it.

## Checkpoints under gVisor

Needs root or the Docker daemon's experimental mode.

`runsc checkpoint` and `restore` would give Docker instances Cell's
checkpoint, filesystem template, and pool features. Docker exposes them only
in experimental mode; calling `runsc` directly needs root and Docker's runtime
state directory.

## Jailed Firecracker on the development machine

Needs root: the jailer runs as root.

Every acceptance run on the development machine uses
`--diagnostic-unjailed`. Jailed qualification (`cell doctor` without
NoNewPrivs, then the suites without `--diagnostic-unjailed`) needs a host
where Cell's service identity can run the jailer.

## A private Docker Hub pull

Needs a Docker Hub account and a private repository.

Registry logins pass against a local registry that requires one (`just
test-registry-login`), and an anonymous pull from Docker Hub works. A pull
with real Docker Hub credentials (`cell secret put`, `cell registry login
registry-1.docker.io --username U --secret S`, `cell pull --runtime docker
docker.io/U/private:tag`) has not run.
