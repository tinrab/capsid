# Alpha candidate native acceptance

The retained portable `0.1.0-alpha.3` candidate has controller format 36, worker
journal format 23, guest bundle version 7, and Firecracker 1.17.0.
Its source-built guest agent and builder are included in the runtime disks.

The [candidate archive](../.artifacts/alpha3-storage-1b1ba0ca/cell-linux-amd64-0.1.0-alpha.3.tar.gz)
is 40,573,840 bytes. Its SHA-256 is:

```text
44fb06de95f5d3af7bb827178c4f6e9902c82c137c696f2957585a9a8d3dee66
```

The executable SHA-256 is
`24f6fb7a3996b4f8826e25a7993cf29160ce03e3b75a0fef2d296e0671ec238e`.
The [summary](../.artifacts/alpha3-storage-1b1ba0ca/native/summary.json),
[source identities](../.artifacts/alpha3-storage-1b1ba0ca/native/source-files.json), and
[build commands and logs](../.artifacts/alpha3-storage-1b1ba0ca/build/build-steps.json)
identify the artifact and evidence. The [final source-tier log](../.artifacts/alpha3-storage-1b1ba0ca/source-final.log)
records 459 passing Rust tests, one ignored native test, five installer tests,
three scratch-placement tests, Clippy, formatting, metadata, and documentation
checks. This is a candidate with open acceptance items, not a completed alpha
release.

## Results against the candidate

Eight drivers complete 105 native checks using the same executable and guest bundle.
Archive-based drivers record the same archive hash. All recorded owned processes
terminate and acceptance state is removed.

| Driver                                                                                                       | Checks | Result and scope                                                                      |
| ------------------------------------------------------------------------------------------------------------ | ------ | ------------------------------------------------------------------------------------- |
| [Installed applications and SSH](../.artifacts/alpha3-storage-1b1ba0ca/native/acceptance-ssh/report.json)    | 20     | Pass on persistent Btrfs storage, including named-volume retention                    |
| [Finite-job behavior](../.artifacts/alpha3-storage-1b1ba0ca/native/jobs/report.json)                         | 13     | Pass including retained results read by another job                                   |
| [Named-volume lifecycle](../.artifacts/alpha3-storage-1b1ba0ca/native/volumes/report.json)                   | 11     | Pass for exclusivity, removal replay, non-root ownership, and eight-volume remounting |
| [Portable runtime](../.artifacts/alpha3-storage-1b1ba0ca/native/portable/report.json)                        | 9      | Pass with Nix and the checkout hidden, including verified registry TLS                |
| [Installed upgrade](../.artifacts/alpha3-storage-1b1ba0ca/native/upgrade/report.json)                        | 10     | Pass from the genuine quiet-supervisor archive, including interrupted activation      |
| [Image compatibility](../.artifacts/alpha3-storage-1b1ba0ca/native/compatibility/report.json)                | 19     | Pass for pinned musl, glibc, shellless, and non-root fixtures                         |
| [Worker ingress and proxy](../.artifacts/alpha3-storage-1b1ba0ca/native/node-networking-current/report.json) | 11     | Pass with distinct worker and proxy loopback addresses                                |
| [Two-worker placement](../.artifacts/alpha3-storage-1b1ba0ca/native/placement/report.json)                   | 12     | Pass for capacity, reconnection, and ordinary service and job examples                |

## Installation and local applications

The packaged installer runs outside the checkout without adding bytecode files.
A real systemd user service uses the default prefix and state paths with a unique
test unit. Repeated installation and `cell up` retain its healthy controller.
Stopping the service and selecting an unreachable remote context does not prevent
`up` from starting the installed local service. Host and guest-asset checks run
before that inactive service starts.

Readiness is bound to the selected service process using Unix peer credentials.
The native driver starts a second daemon and verifies that selecting its socket
is refused without restarting either daemon. A FIFO receipt is rejected within
the command timeout, and a changed receipt mode is refused while the real service
continues running. The source tests separately reject an unsupported API version.

Ordinary `run IMAGE` needs no prepared manifest or guest asset path. The driver
runs pinned public Alpine commands and nginx, verifies application output separately
from progress, and exercises entrypoint, command, environment, working directory,
non-root identity, and exit status overrides. Actual guest PTY execution restores
the client's terminal settings. Binary file copy, logs, controller restart, and
cold stop/start preserve the tested instance's files and execution identities.

In this run, cold public Alpine acquisition and execution took 6.763 seconds.
The cached `--pull never` run took 1.398 seconds. These are individual observations
on this host, not latency guarantees. Compatibility reports separately record image
preparation, warm launch timings, and cache usage.

A real nginx declaration becomes ready, scales to two replicas, and preserves
both serving instances after a replacement returns HTTP 404 during readiness.
The CLI reports `readiness check returned HTTP 404` rather than a debug
representation of the internal observation.
The finite-job example finishes once and retains its result on equivalent reapply.
Additional job checks exercise known-failure retries, retry exhaustion, signals,
timeouts, controller loss, lost replies, and an unknown outcome with a surviving
VM. An acknowledged retry terminates the old VM before replacement.

The genuine upgrade uses the earlier archive with controller format 35 and worker
format 22. Running VMs, streams, and publisher identity survive controller upgrade
and interruption at the activation boundary. An incompatible downgrade is rejected
before selection or unit changes. Retained files survive a new-release cold start.
This does not qualify every upgrade interruption boundary or physical durability.

## Persistent-storage acceptance

All eight drivers use `/var/tmp` on this host's Btrfs filesystem. None defers a
named-volume check. The candidate includes the removal-retry fix found during
[storage exploration](storage-exploration.md).

An auto-removed writer leaves its named volume readable by a replacement VM.
A completed job leaves its saved result readable by another job. The dedicated
volume driver verifies full disk allocation, rejection of competing writable and
read-only attachments before VMM launch, controller restart, stopped-instance
file copy, stop/start, and preservation after instance removal. A sole read-only
attachment reads committed data and rejects writes, including guest-root writes.
Non-root ownership and eight distinct volumes also survive their tested restarts.

Replaying removal succeeds after deletion and after a newer volume takes the old
name. The new volume remains untouched. These results close normal local
persistent-storage acceptance for this exact archive. They do not establish
power-loss durability, replicated storage, or the broader storage fault matrix.

## SSH and worker networking

A copied static client runs through real OpenSSH in a mount namespace with local
KVM masked. Its PATH contains Cell and OpenSSH, and it has no local daemon or guest
bundle. The installed server runs the same ordinary service and job definitions.
Logs, streamed exec, binary copy, and local forwarding work. Disconnecting an
active SSH-backed HTTP stream closes that stream. A new connection succeeds while
the same guest attempt remains alive. Controller restart preserves that attempt.
A changed pinned host key is refused.

The worker and proxy tests use one Linux kernel and routing table. Worker ingress
binds on separate addresses in `127.0.0.2` and `127.0.0.3`; the enrolled proxy binds
on `127.0.0.4`. Actual mTLS connections route application bytes between these roles.
The proxy serves cached routes during a controller outage and releases its routes
on shutdown. Undeclared ports, stale attempt grants, and incorrect identities
cannot receive application data.

The two CPU-bounded worker profiles test final admission rejection, visible pending
capacity, adding a second worker, controller restart, and worker reconnection.
The pinned nginx example runs and scales across both workers with explicit cluster
placement. The ordinary finite-job example runs on a worker, preserves its result
on reapply, and supports copying its result after exit through a management VM.
These are functional cluster checks on shared hardware, not physical-host
qualification or a flat private guest network.

## Reproduce the candidate suite

Use the development environment's KVM, SSH, namespace tools, and trusted fixtures.
The runtime being tested comes from the selected archive. Run:

```sh
uv run --no-project scripts/test_alpha_candidate.py \
	--archive /path/to/cell-linux-amd64-0.1.0-alpha.3.tar.gz \
	--sha256 44fb06de95f5d3af7bb827178c4f6e9902c82c137c696f2957585a9a8d3dee66 \
	--older .artifacts/quiet-supervisor-release/cell-linux-amd64.tar.gz \
	--scratch-root /var/tmp --report-dir /path/to/new-candidate-report
```

The driver rejects volatile or unqualified filesystems, reuses the existing eight
acceptance drivers, and checks their executable identities and cleanup. Its
volume fixture combines the packaged kernel and runtime with the existing trusted
application fixture. Ordinary application and job workflows use OCI images.
The report records each command, driver output, result, and check count.

## Reproduce the bounded application driver

Build a current archive using [the packaging recipe](../docs/packaging.md). On a
supported persistent filesystem, run:

```sh
uv run --no-project scripts/test_alpha.py \
	--archive /path/to/cell-linux-amd64.tar.gz \
	--sha256 ARCHIVE_SHA256 --scratch-root /var/tmp \
	--report-dir /path/to/new-alpha-report
```

For RAM-backed functional acceptance with persistent-volume qualification deferred:

```sh
uv run --no-project scripts/test_alpha.py \
	--archive /path/to/cell-linux-amd64.tar.gz \
	--sha256 ARCHIVE_SHA256 --scratch-root /dev/shm \
	--defer-persistent-storage --report-dir /path/to/new-ram-report
```

The RAM mode reports `diagnostic_partial` and lists its deferred checks. It never
counts the omitted volume case as passed. The driver requires the development
environment's SSH tools, namespaces, static BusyBox, and KVM. Those test utilities
are separate from the installed runtime requirements.

## Audit the retained evidence

Verify the archive payload, executable identity, required reports, cleanup records,
check counts, explicit deferrals, and recorded report consistency with:

```sh
uv run --no-project scripts/audit_alpha_report.py \
	--report-dir .artifacts/alpha3-storage-1b1ba0ca/native \
	--require-persistent-storage --verify-source
```

Omit `--verify-source` when auditing this candidate after later source changes.
The persistent-storage option also requires the recorded application, job, and
volume cases, a supported filesystem, no deferred cases, and successful cleanup.

The audit checks recorded evidence and does not rerun native execution. It rejects
altered archive hashes, changed report results, hidden deferrals, incorrect counts,
and missing driver reports. Independent operator acceptance remains open.

The [earlier alpha.1 summary](../.artifacts/alpha-native-29p1oek4/summary.json)
and its archive retain their original 89-check evidence. They were not overwritten
by this build.

The [alpha.2 summary](../.artifacts/alpha2-native-82c568ae/summary.json)
retains its original 92-check scope and its archive still contains the removal
retry bug. The exploratory source-only results remain separate from this
candidate's completed archive acceptance.

## Open acceptance

Installation and diagnosis by an independent operator remain unverified.
Storage-stress, durability-fault, host filesystem remediation, jailed execution,
and additional physical-host qualification remain deferred. The worker tests
share one physical host; they do not close the physical-host pilot.
