# Cluster pilot hardening

The pilot gate remains open. The current portable release passes authorization
checks and an isolated worker-kernel hard reset. Physical two-host operation,
unflushed storage failures, and the complete fault matrix still need their own
evidence.

## Current package authorization

The proxy release passes nine authorization checks with 68 HTTP/TLS probes,
using its packaged executable without an override. The exercise now covers
proxy enrollment and recovery endpoints, relay metadata, and direct attachment
metadata alongside the original worker and administrator checks. All 12
recorded processes ended, and the private fixture state was removed.

The archive SHA-256 is
`a358ade6b78281281d8a3b8d1ad63960243141c8d59f0d2061d1b09a8689f96f`.
The packaged CLI SHA-256 is
`7190f26c7a2a96c068fd13b18ffdf13a7de2a14aa6abb5e769e2952d440bb20a`.
Evidence is retained in `.artifacts/cluster-pilot-current/auth/`.

```sh
uv run --offline python scripts/test_cluster_auth.py \
  --archive .artifacts/proxy-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-current-cluster-auth-report \
  --diagnostic-unjailed
```

## Live authorization exercise

`scripts/test_cluster_auth.py` boots a real worker VM and drives two enrolled
agents against the actual controller TLS listener. The preceding qualified run is
`.artifacts/cluster-auth/native-4/report.json`. Nine checks cover 58 HTTP or TLS
probes:

- Both legitimate worker certificates authenticate before negative probes.
- Anonymous clients cannot read worker identity, execution, artifacts, or
  attachment channels.
- Worker credentials cannot call administrator routes, including token
  issuance and stopping the running instance.
- One worker cannot use the other worker's session to report observations,
  disconnect it, poll execution, obtain artifacts, or claim attachments.
  Even with its own valid session, it cannot obtain the other worker's image.
- An unregistered certificate signed by the cluster CA and a registered proxy
  role cannot use worker identity, session, execution, or attachment endpoints.
- A genuinely expired registered certificate fails TLS with a certificate
  expiration alert. A self-signed certificate fails with an unknown-CA alert.
- Malformed messages and bodies exceeding the 32 KiB control or 1 MiB execution
  limits fail without changing the live VM or worker session.
- Four stalled TLS handshakes and four incomplete HTTP bodies expire after
  10.01 seconds. The other worker keeps reporting and accepts exec requests.
- Revocation denies identity, execution, artifacts, attachments, and renewal.
  It remains effective after controller SIGKILL and restart. The unaffected
  worker retains its original VM, stops it, and confirms removal.

The VM identity and attempt stay unchanged throughout the probes. Its private
file contains exactly one launch marker. The driver reads its actual VMM PID
and start ticks rather than assuming agent shutdown proves VM termination.
All 12 recorded process identities ended, and the private runtime root was
removed, including fixture keys and credentials.

At this tested portable revision, proxy enrollment was unimplemented.
[Proxy identity verification](proxy-enrollment.md) covers the subsequent development
revision. This authorization test inserts a disposable proxy
record and a CA-signed proxy certificate into this fixture's private registry
to exercise role fencing. Expired and unregistered certificates likewise use
fixture-only signing. These are adversarial inputs, not a public enrollment or
credential mutation workflow. No private keys or enrollment tokens enter the
report.

The exact tested archive is
`.artifacts/worker-failure-release/cell-linux-amd64.tar.gz`, SHA-256
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.
Its packaged CLI SHA-256 is
`21edf63597d9fb5700b59bb522b1e44358c8a4ff2d17736ea95ce2a6de976ff4`.
Controller schema 35, worker journal 21, registry 3, Firecracker 1.17.0, and
guest bundle 7 are unchanged. The exercise uses no executable override.

```sh
uv run --offline python scripts/test_cluster_auth.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-cluster-auth-report \
  --diagnostic-unjailed
```

Choose a fresh report directory. This requires Linux KVM access, the archive,
`openssl`, and the usual diagnostic runtime prerequisites. It does not require
a rebuild, an external service, or a second archive.

The aggregate evidence and rerunnable audit are under `.artifacts/cluster-auth/`.
The earlier driver trials expected an empty cross-worker image response and
attempted removal before stopping the instance. The runtime rejected those
operations; the corrected driver expects denial and explicitly stops before
removal. All failed-trial processes ended and their private state was removed.
Only the final nine-check run counts toward this qualification.

## Cluster workflow across separate kernels

`scripts/test_cluster_hosts.py` now passes six checks using the current package
on the host and an isolated NixOS VM. The host runs the controller and one
CPU-bounded worker. The VM runs a second enrolled worker, its own systemd user
manager, filesystem, and nested Firecracker. Worker control and image transfer
use direct mTLS to the controller's private address. SSH only transfers the
package, enrolls the worker, and controls the test fixture.

The unchanged workload definition first runs on the remote worker. Scaling to
two places one instance on each host. Controller SIGKILL and deployment receipt
replay retain both VM identities, attempts, private files, and one-time launch
markers. Killing the remote agent leaves its VM running. Scale-to-zero retains
its ownership until reconnection supplies actual termination and disk-removal
proof.

The VM has no host filesystem shares. QMP confirms hardware KVM acceleration;
both kernels successfully create KVM VMs. All 11 local and four remote process
identities from the final cluster run ended. An independent SSH readback found
no live recorded remote processes or remaining worker units. The owned QEMU
process ended, and its disk, temporary store image, and fixture SSH keys were
removed. The authorization run separately records 12 ended processes.

Three failed fixture trials remain recorded: an invalid Python file-opening
argument, a state path exceeding the builder socket limit, and an exec probe
issued before workers reconnected. The final driver uses short owned state
paths and waits for current online worker sessions after controller restart.
All failed-trial state was removed. Evidence and a rerunnable audit are under
`.artifacts/cluster-pilot-current/`.

To run against an existing test worker host, provide an SSH configuration with
a pinned host key and a private controller address reachable from that host:

```sh
uv run --offline python scripts/test_cluster_hosts.py \
  --archive .artifacts/proxy-release/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --worker-host cell-test-worker \
  --controller-endpoint 192.168.1.3:9443 \
  --topology physical --diagnostic-unjailed \
  --report-dir /var/tmp/cell-cluster-hosts-report
```

Both hosts require Linux KVM. The remote user requires Python 3 and a systemd
user manager. The driver creates a private fixture and transient worker unit,
then removes them. This command does not reboot either host. Use `--topology virtual`
when either host is a VM. Physical mode rejects detected VMs; independently
powered host qualification also requires the operator's accurate topology
selection. This six-check run uses virtual mode and shares physical hardware.
The additional worker-kernel reset below also leaves physical-host
qualification open.

## Worker-host hard reset

The current package passes nine checks with the optional owned-VM reset:
the six cross-kernel checks above and three reboot recovery checks. The final
run is `.artifacts/cluster-reboot/native/report.json`. It uses actual nested
Firecracker and direct worker mTLS, without an executable override.

The driver starts an explicitly assigned remote instance, writes a private
file, flushes the guest filesystem and worker filesystem, and sends QMP
`system_reset` to the owned worker VM. The worker kernel's boot ID changes;
its machine ID and QEMU process remain unchanged. The restarted worker reports
the same node, instance, and attempt with an unknown application outcome. It
retains the private disk's inode, device, and 32 MiB size. A reboot does not
become a successful application completion or an automatic second launch.

An explicit stop confirms termination, then an explicit start creates a new
attempt on the retained disk. The private file survives and the launch marker
has exactly two entries. Confirmed stop and removal then delete the private
disk. The worker agent is started explicitly after reboot; this exercise does
not qualify automatic service activation on boot.
The subsequent [packaged-worker exercise](worker-installation.md) qualifies
automatic activation for the default persistent worker service.

The remote fixture now records boot ID with PID and process start ticks. Its
liveness checks and cleanup ignore records from earlier boots, even when a PID
could have been reused. The reset command checks the live owned QEMU process,
disk path, QMP socket, and direct SSH host/forwarded-port binding. Physical mode
rejects the VM-reset option before creating a fixture.

Add these options to the cross-kernel command when using an owned VM:

```sh
--topology virtual --worker-vm-inputs /path/to/live-vm-inputs.json
```

The ownership manifest contains `root`, `ssh_port`, `ssh_config`,
`runtime_state_removed: false`, and `vm_process` with its actual `pid` and
`start_ticks`. The root must be a private `/var/tmp/cell-cluster-vm-*` directory.
Start the [qualification VM](../experiments/remote-node-vm.nix) with its disk at
`root/node.qcow2` and QMP at `root/qmp.sock`. Its SSH alias must connect directly
to the forwarded loopback port. Record the actual process start ticks from
`/proc/PID/stat`; a stale ownership manifest is refused.

All 11 local and nine remote process identities from the final run ended. An
independent SSH readback confirmed no live recorded remote processes, no worker
units, and no host filesystem shares. The owned QEMU process ended, and its
disk, temporary store image, and fixture keys were removed. One failed CLI
argument trial and an earlier passing run before stricter target binding are
retained separately. Only the final nine checks count toward this result.

The 171 Rust files and ten Cargo inputs match the source that passed 399 tests
and Clippy with warnings denied. The package and runtime are unchanged; this
work extends the acceptance driver and its fixture. Reports, frozen driver
sources, process observations, and the rerunnable audit are retained under
`.artifacts/cluster-reboot/`:

```sh
uv run --offline python .artifacts/cluster-reboot/audit.py
```

This qualifies recovery of flushed private-disk data across an isolated
worker-kernel hard reset. It does not qualify unflushed writes, named-volume
races, physical power loss, or independently powered hosts.

## Lost client replies across separate kernels

The current portable package additionally passes [eight cross-kernel workflow
checks](cluster-lost-replies.md). Successful deployment and scaling replies are
consumed by a private transport fixture and withheld from the real CLI. Retrying
the same request keeps accepted generations, revisions, replica counts, and
single application launch markers. Controller loss, delayed termination after
agent loss, and reconnect cleanup pass in the same exercise. The fixture loses
client API replies; worker-command response loss, reordered observations, and
physical-host qualification remain open.

## Lost worker-control replies across separate kernels

The unchanged archive also passes [ten combined fault checks](worker-control-loss.md).
A credential-pinned fixture withholds successful worker delivery and terminal
observation replies after controller commit. Exact sequence and payload hashes
survive replay, with no duplicate VM attempt or discarded cleanup proof. This
run includes the client reply-loss, controller restart, and remote-agent loss
checks above. Physical-host faults and packet reordering remain open.

## Old observations after a new attempt

The current archive passes [twelve cross-kernel checks](stale-worker-observation.md).
A genuine terminal worker poll is captured before an instance restarts into a
new attempt. Replaying that old authenticated poll returns HTTP 409 while the
new VMM, running state, and retained private data remain unchanged. The full old
poll includes its old receipt; this does not isolate observation-field handling
or establish arbitrary packet reordering. The same run retains the ten preceding
reply-loss and recovery checks.

## Old observation with a current receipt

The [thirteen-check replay exercise](stale-observation-only.md) pairs the exact
captured old observation with a current receipt from successful worker traffic.
The controller acknowledges the old sequence with HTTP 200 while preserving the
new running attempt, live VMM identity, and private data. This isolates observation
handling from old-receipt rejection. Both kernels share physical hardware;
physical delayed delivery and broader reordering remain unqualified.

## Worker state filesystem exhaustion

The [seventeen-check pressure run](worker-disk-pressure.md) fills a dedicated
1 GiB worker state tmpfs to real ENOSPC. Another worker boots and executes work.
The original worker's supervisor exits, ownership remains unresolved, and freeing
space permits the accepted stop to finish. An explicit restart retains private
data flushed inside the guest before exhaustion. Both nodes and the isolated
VM are cleaned up. The unflushed marker-retention check failed in a separate
recorded run; it is not counted as a passing retention guarantee. Physical disks,
controller storage exhaustion, and combined memory pressure remain unqualified.

The [quiet-supervisor archive](quiet-supervisor.md) now passes 45 diagnostic
checks, including seventeen cross-kernel checks with strict VM survival. The
original quiet VMM stays live under ENOSPC; its status and log publication
metadata remain unchanged. Releasing space completes the accepted stop, and
an explicit restart retains guest-flushed private data. The earlier host storage
block was resolved sufficiently for an owned atomic-write probe and this resumed
qualification. Changed-output failures and physical hosts remain unqualified.

## Worker memory pressure

The [20-check cross-kernel run](worker-memory-pressure.md) holds the disposable
worker below 512 MiB available memory, executes work on the other worker, and
triggers a real kernel OOM. The stress process is the preferred victim; the
original worker agent and application VM survive. Disk and memory pressure are
sequential in this run. Simultaneous exhaustion remains unqualified.

Further storage-dependent qualification is deferred at the user's request.

## Remaining pilot matrix

Existing narrower evidence helps select the next tests. It does not establish
that every case below passes on the current release or on separate machines.

| Plan requirement                                        | Existing evidence                                                                                                                                                          | Remaining pilot coverage                                                                                                                                                                                                                                                           |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Crashes during preparation, reservation, boot, cleanup  | [Preparation interruptions](preparation-recovery.md), [remote dispatch](remote-dispatch.md)                                                                                | Combined cluster resource admission and crash matrix on the pilot hosts                                                                                                                                                                                                            |
| Lost creation replies and repeated requests             | [Remote dispatch](remote-dispatch.md), [worker intent](worker-intent.md), [lost deployment and scale replies across kernels](cluster-lost-replies.md)                      | Physical cross-host response loss and reordered delivery; [worker-control reply loss](worker-control-loss.md) now passes across separate kernels                                                                                                                                   |
| Controller outage and reconnection                      | [Worker-loss recovery](worker-failure.md), this authorization exercise, the cross-kernel cluster workflow above                                                            | The same workload definition across two physical hosts                                                                                                                                                                                                                             |
| Worker restart and host reboot                          | [Worker sessions](worker-sessions.md), [remote volumes](remote-volumes.md), the worker-kernel reset above, [installed-worker automatic activation](worker-installation.md) | Physical-host reboot and unflushed storage recovery; persisted profiles have [their own qualification](worker-configuration.md)                                                                                                                                                    |
| Full disk, memory pressure, output floods, slow clients | [Preparation admission](preparation-resource-refresh.md), [remote attachments](remote-attachments.md), this slow-client exercise                                           | [Worker state ENOSPC with active cluster control](worker-disk-pressure.md) now passes for flushed data; controller storage, simultaneous disk and memory exhaustion, and buffered-write retention remain open; [preferred-victim kernel OOM](worker-memory-pressure.md) now passes |
| Malformed OCI, expansion limits, digest mismatches      | [Image diagnostics](image-diagnostics.md), [metadata policy](metadata-policy.md), [remote dispatch](remote-dispatch.md)                                                    | Pilot-host image failure and recovery matrix                                                                                                                                                                                                                                       |
| Host, metadata, private network, spoofing, IPv6         | [Diagnostic networking](networking.md)                                                                                                                                     | Current cluster topology and host network policy qualification                                                                                                                                                                                                                     |
| Volume races and interrupted shutdown                   | [Remote volumes](remote-volumes.md)                                                                                                                                        | Cross-host storage unavailability and actual reboot                                                                                                                                                                                                                                |
| Stale observations, uncertain jobs, pending deletion    | [Worker-loss recovery](worker-failure.md), [remote history](remote-history.md), [old poll after a new attempt](stale-worker-observation.md)                                | Physical delayed-delivery and cleanup-failure cases; broader reordering variants. [Observation-only replay](stale-observation-only.md) now passes with a current receipt                                                                                                           |
| Expired credentials, wrong roles, undeclared ports      | This exercise, [credential recovery](credential-recovery.md), [ingress](remote-ingress.md)                                                                                 | Combined current-release ingress and credential recovery on pilot hosts                                                                                                                                                                                                            |
| Upgrade, backup, restore                                | [Current portable upgrade](proxy-streams.md#portable-package), [cold restore](cold-restore.md)                                                                             | Cross-host cluster restore with explicit source fencing and external credential consumers                                                                                                                                                                                          |

These tests run in diagnostic unjailed mode. They establish protocol and
lifecycle behavior within that scope. They do not establish production host
containment or qualify a separately enrolled proxy deployment.
