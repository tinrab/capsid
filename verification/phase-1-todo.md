> Archived phase-one checklist. Open items remain unverified. The active worklist is [todo.md](../todo.md).

# Phase 1: run one application reliably in a microVM

Build the first milestone in [plan.md](../plan.md#milestone-1-one-complete-application). Work in section order. Keep blocked acceptance checks open while continuing work that can be verified independently. Check an item only after its behavior is demonstrated, and record the command or test that proves it in the implementation change.

The existing flake packages Firecracker and jailer. A basic KVM guest boot was verified during planning, but full jailed execution remains unverified. The tasks below establish repeatable checks in the repository.

Keep this phase focused on one trusted, prepared test application. Defer OCI conversion, registries, named volumes, file copy, interactive terminals, port publication, internet egress, remote control, clustering, snapshots, and shared workspaces.

## 1. Prove the host can run a jailed VM

- [x] Verify that `nix develop` supplies matching static Firecracker and jailer binaries.
- [x] Use the host Rust toolchain, record its version, and verify that the workspace builds inside `nix develop`.
- [x] Turn `cell-cli` into a `cell` executable with a `doctor` command.
- [x] Check Linux x86-64, usable KVM, systemd, cgroup v2, required binaries, disk headroom, and the permissions needed by the worker and jailer.
- [x] Probe KVM by creating a VM, then release the probe resources. Checking that `/dev/kvm` exists is insufficient.
- [x] Report failed checks with corrective instructions and a nonzero exit status. Keep host configuration changes out of `doctor` and the development-shell startup.
- [ ] Add a repository-owned smoke test that boots a pinned guest through the actual jailer with default seccomp filtering enabled.
- [ ] Have the guest emit a recognizable readiness message, write to its private disk, and shut down cleanly.
- [ ] Verify the write through a separate verification guest after shutdown. Do not mount a guest-modified filesystem on the host.
- [ ] Clean up smoke-test processes, cgroups, sockets, and temporary files on success and failure.
- [ ] Run the test on a host with the required privileges. Report missing privileges as a blocked check, not a successful jailed-boot test.

Evidence: [host qualification results](phase-1.md). `scripts/smoke.py` implements the two-guest test. Its unjailed diagnostic passed, but the jailed checks above remain open because this session cannot obtain jailer privileges.

## 2. Make a repeatable prepared application fixture

- [x] Add a build script for a pinned kernel, minimal guest runtime, and a small test application. Record artifact checksums and compatible versions.
- [x] Give the application a long-running mode that emits numbered log messages, responds to termination, and exposes a readiness marker.
- [x] Add application modes for a known exit code and an ignored termination signal, for later lifecycle checks.
- [x] Define a minimal prepared-artifact manifest with architecture, artifact paths or identifiers, checksums, and application arguments. Keep this a development input, not a new public image format.
- [x] Validate the manifest and artifacts before allocating VM resources. Restrict this phase's preparation path to trusted fixtures.
- [x] Use a read-only application filesystem and a private writable ext4 disk, combined with OverlayFS inside the guest.
- [x] Keep guest management binaries separate from application files.
- [x] Boot two copies and prove that writes in one instance do not change the other instance or the prepared fixture.

Evidence: [application and protocol results](phase-1.md#application-and-guest-protocol) and [CLI workflow results](phase-1.md#local-cli-and-worker-recovery). These functional checks used explicitly unjailed KVM guests. Manifest validation now runs in the client before transfer and in the daemon before durable creation and VM admission.

## 3. Establish local ownership and durable state

- [x] Add only the phase-one domain types: prepared artifact, instance, run attempt, operation, and owned resources.
- [x] Give instances and run attempts distinct IDs. Represent desired state, observed state, startup failure, application exit, and unknown outcomes explicitly.
- [x] Persist controller intent in local SQLite and maintain a separate worker journal for owned resources and execution observations.
- [x] Record intent before side effects. Give create requests stable IDs so retrying a lost response cannot launch a second VM.
- [x] Run the local controller and worker behind a protected Unix socket with a versioned API.
- [x] Keep CLI request handling separate from host execution. Reject unsupported requests before allocating resources.
- [ ] Document explicit privileged installation, then implement idempotent `cell up` for the local service.
- [x] Restrict helper operations to typed requests for cell-owned resources. Keep arbitrary commands and caller-selected host paths out of the privileged interface.
- [ ] Verify that repeated setup and repeated create requests preserve one service and one intended instance.

Evidence: [durable-state results](phase-1.md#durable-host-state) and [CLI workflow results](phase-1.md#local-cli-and-worker-recovery). The API and diagnostic worker now use these stores. Native installation and the default systemd path are implemented but remain unverified without host privileges.

## 4. Launch and supervise the application

- [ ] Create an independent systemd service containing the VM supervisor and jailed Firecracker process for each run attempt.
- [ ] Configure service ownership so restarting the worker does not stop the VM. Disable independent automatic application restarts in the supervisor service.
- [ ] Track the systemd service, process identity, host boot identity, attempt ID, disks, cgroup, and socket paths in the worker journal.
- [x] Use separate sockets for the Firecracker API and guest vsock transport.
- [x] Launch without a guest network device. Carry guest management over vsock.
- [ ] Enforce CPU, memory, process, writable-disk, and log limits outside the guest. Reserve host headroom and writable capacity before boot.
- [x] Add a versioned guest handshake with bounded messages and a startup deadline. Replace fixed startup sleeps with observed readiness.
- [x] Implement guest initialization, application launch, child reaping, and signal forwarding.
- [x] Distinguish agent readiness, successful application launch, and the fixture's application readiness. Return from detached `run` after successful application launch.
- [x] Persist the application's exit result before guest shutdown when possible. Preserve an unknown outcome if the result cannot be established.
- [x] Shut down the VM and remaining guest processes when the main application exits. Retain instance storage until removal.
- [ ] Verify that invalid artifacts, jailer failure, guest timeout, and application failure produce distinct diagnostics.

## 5. Complete the CLI workflow

The command sequence below is the acceptance workflow. `--prepared` and the manifest path are proposed development syntax to establish during this phase.

```sh
cell doctor
cell up
cell run -d --name hello --prepared ./fixtures/hello/prepared.json
cell ps
cell inspect hello
cell logs hello
cell exec hello -- echo works
cell stop hello
cell rm hello
```

- [x] Implement detached `run`, `ps`, and `inspect` with instance identity, attempt identity, startup stage, and failure reason.
- [x] Implement bounded application and serial logs that survive worker restart and remain readable after application exit.
- [x] Implement `logs -f` with offsets, backpressure, and explicit truncation reporting.
- [x] Implement noninteractive `exec` with argument arrays, stdout, stderr, and exit status. Avoid shell interpolation.
- [x] Deduplicate exec creation by request ID. Report uncertainty when recovery cannot establish whether the command ran.
- [x] Implement `stop` with a termination signal, grace deadline, and forced VM termination if the guest does not cooperate.
- [x] Persist stop intent before signaling. Repeated stops must remain safe after a worker restart.
- [x] Implement `rm` for stopped instances. Retain pending deletion until owned resources are confirmed removed.
- [x] Preserve application execution when a CLI or log-stream connection disconnects.
- [ ] Run the complete workflow against the fixture and verify the expected logs, `works` output, exit status, and cleanup.

The complete diagnostic workflow passes, including forced VMM termination when the agent stalls. The literal installed-service workflow, including `cell up`, still requires privileged acceptance. Native service ownership and systemd cleanup remain open checks.

## 6. Prove recovery and containment

- [x] Restart the worker while the application runs. Reconcile the existing VM and prove that no new attempt launched.
- [ ] Recover identity from systemd, process, attempt, and host boot information. Reject stale PID records and observations from older attempts.
- [x] Crash the worker after reserving resources, after spawning Firecracker, and during deletion. Resume or clean up each operation without orphaned resources.
- [x] Drop a create response and retry the same request. Verify that exactly one run attempt exists.
- [x] Drop an exec response and retry the same request. Verify that the command's observable side effect occurs once within that attempt.
- [x] Kill Firecracker unexpectedly. Distinguish VM failure from a confirmed application exit, and keep the result inspectable.
- [ ] Reboot the host. Mark interrupted attempts appropriately and verify that the default no-restart policy does not silently rerun them.
- [ ] Exercise memory pressure, a guest process flood, a full writable disk, and excessive logs. Verify that host limits remain effective.
- [x] Exercise malformed guest messages and an unresponsive guest agent. Verify bounded host resource use and successful forced cleanup.
- [ ] Verify that unauthorized local users cannot access the daemon socket or VM control sockets.
- [ ] Repeat create, stop, and remove cycles while checking for leftover processes, cgroups, sockets, disks, and systemd units. Record the cycle count and resource baseline.

Evidence: [crash and pressure diagnostics](phase-1.md#crash-recovery-and-bounded-operation). Real unjailed KVM checks cover five worker crash boundaries, forced stop, a full private disk, bounded logs, and ten lifecycle cycles with an empty child-process baseline. Cgroup and systemd-unit checks remain open. `scripts/test_containment.py` provides the privileged memory-pressure, process-flood, and unauthorized-socket checks; it reports `BLOCKED` here.

## 7. Close the phase

- [x] Add focused automated checks for state transitions, request deduplication, and interrupted cleanup.
- [x] Provide one documented real-KVM acceptance command covering boot, readiness, exec, logs, worker restart, stop, and removal.
- [x] Make privileged tests report skipped or blocked execution explicitly. Keep them distinguishable from passing tests.
- [x] Run formatting, lint, and workspace tests inside the development environment.
- [ ] Record the host, kernel, Firecracker version, artifact checksums, test commands, and results for the successful acceptance run.
- [ ] Have another operator reproduce installation and the acceptance workflow using repository documentation.
- [ ] Review the result against the first milestone in `plan.md`. Start automatic OCI preparation only after this workflow and its recovery checks pass.
