# Idea

I have an idea for a project and I need you to tell me if it makes sense to pursue. I was thinking of building an orchestration tool similar to Kubernetes (or maybe Nomad) but on Firecracker KVM VMs using Rust. Nodes would be able to act as proxies, workers, etc. and connect to each other, or not. I have some other ideas, but basically it would be Kubernetes in Rust and Firecracker instead of Docker.

I imagine this as being "the last work orchestration tool you'll ever need."

For example, let's say the tool would be called "cell."\
Config should be minimal. You'd be able to run "$ cell proxy", "$ cell node", "$ cell scaler", and so on, on a single server or multiple. Specifics how networking is done and stuff, is up to debate.\
The use cases are similar to Kubernetes, isolation for AI agents (similar to https://github.com/perplexityai/SPACE), agents like opencrawl, and anything else you can think about.
Maybe even have an option to use libp2p for networking and using this tool to build a cryptocurrency on top of it.
Another example is AI agents swarm: an agent that spawn many other agents, each of which runs a chromium browser and visits websites, then all gather reports, the main agent then processes it and stores it.
Another example is a possibility of providing support for Raft (with https://github.com/tikv/raft-rs) and enabling building infrastructure pieces, like distributed stores.
Or distributed compute on demand (even with GPUs); a dev writes some Python code and pushes it to a cell worker (role tbd), this worker then sends it to several other workers, which they run it in another process, container, or microVM.
Our tool could offer what Modal is building: https://modal.com/blog?category=Engineering.
I imagine this tool being sort of a general porpose runnable primitive that you can build stuff on top of it.
Other similar projects are obviously Kuberentes, Cloudflare's durable objects, or https://github.com/denoland/celld.

Relevant projects to research:

- thirdparty/nvx
- thirdparty/flintlock
- thirdparty/celld
- thirdparty/kubernetes
- thirdparty/SPACE
- boat.dev: https://docs.boat.dev/quickstart

I want Firecracker, at least initially, but in the future, we might also support Docker and also with gVisor and other stuff.

# Design

There is a coherent product here: a small, composable platform for running isolated workloads on your own machines, with an equally straightforward experience on one server or a small cluster.

I would make the initial goal concrete:

> **Run an agent session, a job, or a web service in a microVM; add another host without changing how you deploy.**

Rust and Firecracker are reasonable implementation choices. The reasons someone would adopt cell, though, would be its operational simplicity, workload model, networking, and recovery behavior.

My main reservation is that **the existing projects are closer to your proposal than you might expect—including SPACE itself.** That makes this worth a focused investigation and prototype before committing to a broad orchestrator.

## 1. Where this fits in the existing ecosystem

One useful separation is between **orchestration**, **application packaging**, and **execution isolation**.

Kubernetes communicates with runtimes through CRI, and Kata Containers already provides a path to running Kubernetes workloads with Firecracker. You can change the isolation mechanism while retaining Kubernetes. Consequently, cell’s opportunity would come from offering a better overall operating model for a particular audience. [Kubernetes](https://kubernetes.io/docs/concepts/architecture/cri/?utm_source=chatgpt.com)

These are the closest comparisons I found:

| Project                                                             | Relevant existing capabilities                                                                                                                                                          | What that means for cell                                                                                                                                                 |
| ------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **[SPACE](https://github.com/perplexityai/SPACE)**                  | Already implemented in Rust, with Firecracker sandboxes, templates, command execution, and lifecycle management. Its architecture supports both Kubernetes and a direct worker adapter. | “Rust + Firecracker + no required Kubernetes” already has substantial overlap. Operational simplicity or a different workload experience would need to distinguish cell. |
| **[E2B Runtime / Embed](https://github.com/e2b-dev/runtime)**       | A complete Firecracker backend: API, node orchestrator, guest agent, proxy, and template builder. Embed packages it for a single machine.                                               | A serious alternative for the agent sandbox use case, including self-hosting.                                                                                            |
| **[Kata Containers](https://katacontainers.io/)**                   | VM isolation integrated with existing container orchestration.                                                                                                                          | Strong alternative for people who already operate Kubernetes and mainly need stronger workload isolation.                                                                |
| **[Fly Machines](https://fly.io/docs/machines/overview/)**          | A relatively direct VM lifecycle API underlying higher-level application orchestration.                                                                                                 | A useful reference for the developer experience cell could provide on an operator’s own hardware.                                                                        |
| **[Microsandbox](https://github.com/superradcompany/microsandbox)** | A Rust, local-first microVM runtime/library with familiar image, command, snapshot, and SDK workflows; currently described as beta.                                                     | A relevant comparison for the single-machine developer experience.                                                                                                       |

SPACE’s Rust implementation and direct adapter are documented explicitly. Its controller stores desired state in PostgreSQL and coordinates worker services; Kubernetes is one deployment option. [GitHub](https://github.com/perplexityai/SPACE?utm_source=chatgpt.com) E2B’s runtime describes the complete stack above, while its September 30, 2026 Embed release explicitly targets one machine and directs multi-machine deployments toward its BYOC offering. [GitHub](https://github.com/e2b-dev/runtime?utm_source=chatgpt.com) Fly’s API and Microsandbox’s scope are documented in their respective guides. [Fly.io](https://fly.io/docs/machines/overview/?utm_source=chatgpt.com)

There is also unusually close architectural prior art in **[Overdrive](https://overdrive.sh/)**. It describes an integrated Rust platform with microVMs, networking, and workload orchestration, although it currently identifies itself as single-node, pre-production, and source-available. That demonstrates interest in this design direction; it does not establish that the operational problem has been solved. [Everything you run, on one platform](https://overdrive.sh/?utm_source=chatgpt.com)

And since you mentioned Nomad: a community Firecracker driver exists, but its current README says its last working Firecracker version is **0.25.2**, with work required for newer releases. I would assess it as potential prior art or a development starting point. [GitHub](https://github.com/cneira/firecracker-task-driver?utm_source=chatgpt.com)

**My inference from this landscape:** the most promising hypothesis is a small, independently operated cluster that makes **services, jobs, and interactive sandboxes** feel like parts of one simple system. Whether existing tools leave enough pain there needs hands-on validation.

## 2. The workload model I would choose

I would initially assume:

- A handful to a few dozen Linux hosts.
- One region or reasonably well-connected location.
- CPU workloads.
- Mostly ephemeral execution.
- Operators who want to own the infrastructure without assembling a large platform.

That supports several plausible use cases: coding agents, browser and crawling sessions, execution of user-supplied code, CI jobs, preview environments, and ordinary HTTP services.

The combination could be useful. For example, an application’s API runs as a service, while that API starts isolated agent sessions on the same infrastructure.

### Four main user-facing concepts

| Object       | Meaning                                                                                                                |
| ------------ | ---------------------------------------------------------------------------------------------------------------------- |
| **Template** | An immutable starting environment: application filesystem, guest configuration, and runtime compatibility information. |
| **Sandbox**  | A particular isolated environment with its own writable state, resource limits, connectivity, and lifetime.            |
| **Job**      | Finite work, with a command, timeout, and explicit retry policy.                                                       |
| **Service**  | A desired number of continuously running instances, with readiness checks and routing.                                 |

Internally, I would introduce an **allocation**: one execution attempt on one worker, with an ID and generation. Jobs and services would both use that machinery.

This distinction prevents a lot of confusion. A service is the intent to keep an application running. An allocation is the particular VM currently trying to fulfil that intent.

A sandbox should support several commands within the same environment. An agent often needs to install dependencies, edit files, start a background process, and inspect the result. **The natural isolation unit is usually a task or session**, rather than each individual shell command.

Separate trust domains should receive separate VMs. Processes inside one sandbox share its security boundary.

### CPU agents are a good first target

An agent that calls a model API and runs Python, a browser, or a compiler locally fits this model well.

I would treat GPU execution as a separately validated capability. Firecracker’s upstream VFIO passthrough tracking issue is currently open and marked work in progress, so GPU support would introduce an unnecessary dependency into the first release. [GitHub](https://github.com/firecracker-microvm/firecracker/issues/5679?utm_source=chatgpt.com)

## 3. Your role-based CLI makes sense

The idea behind `cell proxy`, `cell node`, and `cell scaler` is sound: **roles can be placed independently while sharing one implementation and configuration model**.

The missing role is the component that owns desired state and scheduling authority.

I would sketch it like this:

| Command        | Responsibility                                                                             |
| -------------- | ------------------------------------------------------------------------------------------ |
| `cell up`      | Run the complete system on one machine.                                                    |
| `cell control` | API, durable desired state, scheduler, and reconciliation.                                 |
| `cell node`    | Run allocations, supervise Firecracker, manage local networking and disks, enforce limits. |
| `cell proxy`   | Route authorised traffic to ready workloads.                                               |
| `cell scaler`  | Eventually adjust desired capacity through the control API.                                |

The following syntax is a design sketch:

```sh
# Complete single-machine installation
cell up

# Distributed installation, on the relevant hosts
cell control --bootstrap
cell node --join <join-token>
cell proxy --join <join-token>
```

The join token could carry the control-plane address, a pinned cluster identity, and short-lived enrollment credentials. Joining would establish a persistent node identity with an appropriate role.

For the single-machine case, the components can run together. An operator should not have to understand four daemon configurations before running their first workload.

Conceptually:

```mermaid
flowchart TD
    A["CLI / SDK"] --> C["Control API and scheduler"]
    C <--> D[("Desired state")]
    C -. "Assignments" .-> W["Worker agents"]
    C -. "Route updates" .-> P["Proxy"]
    U["Application traffic"] --> P
    P --> W
    W --> V["Firecracker microVMs"]
```

The diagram shows logical flows. The underlying worker connections can be initiated outbound, which becomes useful for restricted networks.

Two boundaries matter here:

**The controller owns placement and lifecycle intent.** A scaler changes that intent through the API; it does not independently start VMs.

**Application traffic has its own path.** The controller should not become the relay for every HTTP response, terminal stream, and downloaded artifact.

Also, a single cell binary would still manage supporting artifacts: Firecracker, its jailer, guest kernels, guest images, and host networking configuration. Packaging those cleanly is part of the product.

## 4. “Nodes connect to each other, or not” needs a precise definition

There are several different forms of connectivity hiding in that phrase:

1. **Management connectivity:** workers receive assignments and report status.
2. **Ingress:** users reach a workload.
3. **Egress:** a workload reaches the internet or selected services.
4. **Workload-to-workload connectivity:** applications communicate across workers.

Those should be independently controllable.

### My first networking design

I would start with **isolated local guest networks and worker connections to designated proxies**.

Each worker would:

- Maintain an authenticated connection to the controller.
- Create local networks for its VMs.
- Maintain an outbound connection to a proxy when published workloads need one.
- Enforce guest egress policy on the host.

This allows worker A and worker B to operate without direct connectivity to each other.

For example, incoming HTTP traffic could flow through a proxy and then over the connection initiated by the target worker. Private service calls could initially use a similar gateway path.

That has measurable costs: relay bandwidth, additional latency, and dependency on proxy capacity. For a first version, those are understandable tradeoffs. A direct routed network can become a later option if real workloads require it.

A worker disconnected from **all** control and proxy endpoints can continue previously authorised local execution, depending on policy. It cannot receive new cluster instructions. Truly disconnected operation would need a separate autonomous mode with explicit rules for later reconciliation.

### Keep connectivity configuration small

I would expose independent choices along these lines:

| Concern                | Initial choices                                            |
| ---------------------- | ---------------------------------------------------------- |
| Guest egress           | None; public internet; eventually a restricted allowlist   |
| Published endpoint     | None; authenticated private endpoint; public HTTP endpoint |
| Private service access | Explicit named services                                    |

For an agent environment, `egress = "none"` should still permit management operations such as exec and file transfer through the host-to-guest channel.

For a crawling job, public egress should still exclude host management interfaces, cloud metadata endpoints, and other protected destinations.

Firecracker itself does not perform network filtering: its production guidance explicitly places that responsibility on the host. This is therefore core cell functionality. [GitHub](https://github.com/firecracker-microvm/firecracker/blob/main/docs/prod-host-setup.md?utm_source=chatgpt.com)

I would also be careful with domain allowlists. Enforcing “this sandbox may contact only these HTTP destinations” requires more than looking up domain names and putting the resulting IPs into a firewall. A constrained egress proxy, destination validation, and host rules preventing bypass give you a more tractable contract.

## 5. Preserve familiar images and build the VM machinery underneath

I would keep OCI images as the main application input.

Users should be able to bring an image they already build. Cell would convert or materialise that image into an environment Firecracker can boot.

Firecracker requires Linux/KVM access and a bootable guest environment, including a kernel and root filesystem. Its emulated disks use host backing files, and its network devices use host TAP interfaces. Those pieces remain the integrator’s responsibility. [raw.githubusercontent.com](https://raw.githubusercontent.com/firecracker-microvm/firecracker/main/docs/getting-started.md?utm_source=chatgpt.com)

A reasonable image path would be:

1. Resolve the application image to an immutable digest.
2. Materialise its filesystem into a compatible guest disk.
3. Pair it with a pinned kernel and a small cell guest agent.
4. Create private writable storage for the allocation.
5. Start the VM and establish the guest management channel.
6. Apply allocation identity, configuration, and credentials.
7. Start the application and wait for readiness.

I would preserve familiar entrypoint, command, environment, working-directory, and user behavior wherever possible.

For the storage implementation, pick **one supported strategy** initially. A private raw disk clone with an established copy-on-write backend is a reasonable direction. Multiple storage backends would multiply recovery and compatibility cases early.

### Use a small guest agent

The guest agent could provide:

- Command execution and exit status.
- Terminal attachment.
- File upload and download.
- Readiness information.
- Graceful shutdown.

A vsock channel lets guest management operate independently of guest IP networking. Keep that protocol narrow and treat guest responses as untrusted input.

Cell should drive Firecracker through its supported local API and supervise it as a separate process. I would keep the VMM implementation upstream.

### Make readiness explicit

These events are different:

- The API accepted the request.
- The allocation was assigned.
- Firecracker started.
- The guest agent connected.
- The application became usable.

Expose an operation ID and observable state transitions. A synchronous CLI can wait for readiness while the underlying API remains asynchronous.

For example:

```sh
cell sandbox create \
  --image ghcr.io/acme/agent:1 \
  --ttl 30m \
  --egress none

cell exec <sandbox-id> -- python main.py
```

A simple service configuration could look like:

```toml
name = "api"
kind = "service"
image = "ghcr.io/acme/api:1"
replicas = 2
cpu = 1
memory = "512MiB"

[http]
port = 8080
health = "/health"

[network]
egress = "none"
```

The value of minimal configuration comes from well-defined defaults: what storage survives, how updates happen, when traffic becomes eligible, and what happens after a failure.

## 6. The control plane should start small—and have explicit failure semantics

For the first useful version, I would use:

**One controller with a durable SQLite database, plus local allocation journals on workers.**

That can manage multiple workers. It simply means the control plane initially has no automatic failover.

A controller outage would pause new scheduling and configuration changes. Existing workloads could continue according to their locally enforced policies.

This is a manageable initial contract.

### Separate desired state from observed state

A request should durably record intent before initiating side effects.

The controller then reconciles that intent with observations from workers. If a response is lost, the system can retry an operation using the same allocation identity instead of creating an unrelated second VM.

Each allocation needs a generation so a delayed message from an earlier execution cannot overwrite the current execution’s status.

Workers need their own recovery logic too. After a daemon restart, a worker should inspect its journal and owned processes, disks, sockets, cgroups, and network resources. It should be able to recover supervision of surviving VMs and clean up incomplete allocations.

A host reboot is a different event. Stale local records should not cause a worker to independently resurrect old assignments before reconciling with the controller.

### Start with an ordinary scheduler

The first scheduler can:

1. Filter by architecture, runtime compatibility, labels, CPU, memory, and disk capacity.
2. Reserve resources transactionally.
3. Prefer suitable nodes with cached images.
4. Ask the selected worker to admit the allocation.
5. Let that worker perform a final local resource check.

Reserve memory for the guest **and** host-side overhead. Initially, conservative memory admission will make the system easier to understand.

Also bound concurrent downloads and VM launches. A host can have enough eventual capacity while being unable to start everything simultaneously without saturating storage.

### Unreachable does not mean stopped

This is the most important distributed-systems issue in the design.

Suppose worker A runs a job, loses contact with the controller, and continues executing. The controller assigns a replacement to worker B. There are now two executions.

A database constraint saying “one active allocation” cannot stop the original physical VM.

I would define behavior explicitly:

| Event                            | Initial behavior                                                                      |
| -------------------------------- | ------------------------------------------------------------------------------------- |
| Controller unavailable           | Existing authorised workloads continue; new placements and scaling pause.             |
| Worker unreachable               | Mark its allocations unknown or unreachable. Their execution may still be continuing. |
| Sandbox host dies                | Report the lost session. A fresh VM would be a new environment.                       |
| Stateless service loses a worker | Allow replacement, with the possibility of transient duplicate execution.             |
| Job outcome becomes uncertain    | Follow its declared retry policy and expose the uncertainty.                          |
| Old worker reconnects            | Reconcile generations and retire stale allocations.                                   |

**API idempotency and execution idempotency are separate.** An idempotency key can prevent duplicate logical job creation. It cannot guarantee exactly-once effects on an external database or API.

For exclusive stateful failover, you eventually need fencing enforced by the actual write destination, or confirmation that the old host can no longer execute. Lease expiry alone is insufficient as a universal guarantee.

That is why I would leave automatic failover of stateful volumes outside the first release.

### Add control-plane HA deliberately

Once users need it, replicated control state is a reasonable next step.

An existing Raft implementation can help, but it still leaves storage, transport, membership, upgrades, and recovery integration to the application. OpenRaft’s public interfaces make those responsibilities visible. [Rust](https://docs.rs/openraft/latest/openraft/?utm_source=chatgpt.com)

Joining a worker should not automatically make it a consensus voter. Worker membership and control-plane quorum membership serve different purposes.

## 7. Snapshots would be valuable, but they deserve their own design

Snapshots are attractive for agent environments:

- Quickly create a prepared Python or browser environment.
- Suspend an idle session.
- Resume work later.
- Fork a workspace for parallel attempts.

I would distinguish two features:

**Template cloning** creates fresh environments from an approved, prepared base.

**Session checkpointing** preserves the state of a particular user’s environment.

The second carries more complicated ownership, persistence, and recovery semantics.

Firecracker snapshots contain VM memory and machine state; disk files are managed separately by the integrator. Its documentation also says restored network connectivity is not guaranteed, vsock connections reset, and production restores require matching software and hardware configurations. Clone uniqueness needs attention even with guest-kernel randomness reseeding, because userspace can retain cached identities and credentials. [GitHub](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/snapshot-support.md?utm_source=chatgpt.com)

My proposed rules would be:

- Build reusable templates before injecting tenant secrets.
- Re-establish guest identity and management connections after restore.
- Validate snapshot compatibility before scheduling it.
- Make storage durability explicit.
- Treat external connections as something the application may need to recreate.
- Recreate environments from approved bases between tenants.

A forked VM also does not fork its external database, remote API, or already-issued side effects.

For the first implementation, I would establish correct cold boot and cleanup behavior, then add prepared templates and snapshot acceleration.

### Measure the complete start path

Firecracker’s documented ≤125 ms boot figure measures `InstanceStart` to the start of guest `/sbin/init` under specific conditions. Its ≤5 MiB figure describes VMM overhead in a particular configuration, rather than the total memory consumed by an application sandbox. [raw.githubusercontent.com](https://raw.githubusercontent.com/firecracker-microvm/firecracker/main/SPECIFICATION.md?utm_source=chatgpt.com)

Cell’s useful measurements would be request-to-successful-command and request-to-ready-application, including image retrieval, disk creation, guest initialization, and application startup.

## 8. Isolation needs to cover the surrounding platform

Firecracker provides an important execution boundary. Cell would own the privileged machinery around that boundary.

I would make these part of the first usable implementation:

- **Contained VMM processes:** jailer, privilege separation, and appropriate host limits.
- **A narrow privileged worker component:** networking and disk operations should have a small exposed interface.
- **Bounded resources:** memory, CPU, disk writes, network traffic, and logs.
- **Authenticated management:** cluster roles and tenant permissions must be separate.
- **Allocation-scoped access:** terminal and file access should target a specific authorised environment.

Firecracker’s production guidance calls for jailer-based containment, host configuration, resource controls, and ongoing host maintenance. [GitHub](https://github.com/firecracker-microvm/firecracker/blob/main/docs/design.md?utm_source=chatgpt.com)

For agents, credential handling could eventually become a meaningful feature. A broker can perform selected authenticated operations without placing long-lived credentials inside the guest. That still requires careful authorization: an agent can misuse whatever capabilities it is granted.

One easily missed implementation hazard is extracting files by mounting a tenant-modified guest filesystem directly into the privileged host. I would design file transfer through a constrained guest protocol or a dedicated isolation boundary.

## 9. Scaling and Rust: useful choices, kept in proportion

### Separate workload scaling from machine provisioning

`cell scaler` could mean two different things:

| Scaling layer              | Action                                                                  |
| -------------------------- | ----------------------------------------------------------------------- |
| **Workload scaling**       | Change service replicas, job concurrency, or prepared sandbox capacity. |
| **Infrastructure scaling** | Provision or remove physical/cloud worker machines.                     |

I would implement workload scaling first. Machine provisioning introduces provider credentials, bootstrapping, capacity delays, and draining policy.

For agents, queue age, waiting requests, occupied sessions, and available prepared environments may be more useful than CPU utilization alone. A session can be waiting on a model response while retaining valuable state.

The scaler should update desired state through the controller. The scheduler remains responsible for placement.

### Rust is a good implementation choice

Rust fits a project involving asynchronous APIs, long-lived connections, process supervision, and privileged systems code.

I would structure the implementation around responsibility boundaries such as:

- Shared resource types and lifecycle state machines.
- Control-plane reconciliation and scheduling.
- Worker supervision and recovery.
- Firecracker integration.
- Proxying and access control.
- Guest management.

I would create a clear boundary around the runtime integration while implementing only Firecracker initially. That preserves room for future capabilities without paying for several runtime implementations immediately.

Before building every layer yourself, I would also prototype against SPACE’s worker interfaces. Its versioning policy distinguishes service contracts from internal Rust crate compatibility, so I would evaluate the RPC boundary carefully before embedding its internal crates. [GitHub](https://github.com/perplexityai/SPACE/blob/main/docs/versioning.md?utm_source=chatgpt.com)

## 10. What I would actually build first

The first milestone should test the proposed advantage:

> **One real agent job and one HTTP service, running across two workers, with a small installation process and understandable recovery behavior.**

I would approach that in three stages.

### Stage 1: Validate the gap

Run representative workloads against SPACE, E2B Embed, and a local runtime such as Microsandbox.

Record where the friction actually appears:

- Installation and host prerequisites.
- Building an application environment.
- Exec, logs, and file transfer.
- Adding another worker.
- Running services alongside sandboxes.
- Diagnosing failed starts.
- Understanding what survives failure.

These comparisons should produce a specific reason to build cell. “I can make this workflow substantially easier” is actionable.

### Stage 2: Build one complete path

Implement:

- `cell up`, `cell node`, and a control API.
- One image-materialization path.
- Sandbox create, exec, inspect, logs, terminate, and timeout.
- A finite job with explicit retry policy.
- A minimal service with replicas, readiness, and an HTTP route.
- Durable controller state and worker recovery.
- Two-worker placement.

The first service implementation only needs a basic update strategy. Stateful storage, multi-region behavior, generalized networking plugins, and a large extension API can remain later design work.

### Stage 3: Test the operational promise

Deliberately:

- Restart the controller.
- Restart a worker daemon while VMs remain alive.
- Lose a worker host.
- Interrupt networking during startup.
- Lose a response after an operation succeeded.
- Exhaust disk capacity.
- Repeatedly create and delete environments.

The result should always be explainable through the API and CLI. “Pending because there is no compatible worker with enough memory” is useful. An environment stuck indefinitely in an undifferentiated “starting” state is not.

Measure cold-cache and warm-cache startup separately, tail latency during bursts, useful workload density, resource reclamation, and operator effort.

**My recommendation is to pursue that prototype.** As a systems project, it has plenty of worthwhile depth. As an adoption-oriented project, I would require the prototype to demonstrate a concrete advantage over the alternatives before expanding it.

The version of cell I find compelling is a small platform where an operator can understand the whole system: what is running, who owns it, what it can reach, and exactly what happens when a machine disappears. If you can deliver that experience across a few hosts with substantially less setup and maintenance, there is a good reason for it to exist.
