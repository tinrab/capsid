# Stopped remote copy verification

`cell cp` uploads and downloads files on stopped instances assigned to enrolled
workers. The controller accepts an independent management grant, and the worker
boots a temporary microVM with exclusive access to the existing private disk.
The application entrypoint, configuration, attempt, and stopped result remain
unchanged. The host never mounts the guest filesystem.

Agents advertise `management_version = 1`. Controller schema 30 and worker
schema 20 fence older readers from ignoring helper ownership. The guest bundle,
management wire protocol, and Firecracker 1.17.0 remain unchanged.

## Runtime delivery and ownership

The controller prepares a content-addressed image variant using its configured
management kernel and runtime, retaining the original application filesystem.
It sends verified assets through the worker's existing artifact downloader.
Every request requires the current authenticated worker session and an accepted,
open, unexpired helper grant. The manifest and asset routes reject a different
node, instance, helper, or digest. Closing the grant removes artifact access.

Helper ownership is independent of the application attempt. Start and removal
wait for worker termination proof accepted by the controller. Upload success
also waits for that acknowledgement. A download can finish from its immutable
scratch snapshot after helper termination. Scratch remains charged until the
body releases it. Each worker admits at most two management jobs, and the
controller admits at most two concurrent copy bodies.

HTTP upgrade returns before command acknowledgement and runtime acquisition.
The bounded stream applies backpressure while the worker prepares its helper.
Controller cancellation, peer disconnection, grant expiry, and agent recovery
converge to helper cleanup. The transfer deadline remains five minutes.

The controller retains verified upload receipts in accepted history. Replaying
a matching receipt requires no new helper and can succeed while a worker
reconnects or after retained restart. Attempt preconditions still apply.
Changing the contents or destination under that request ID fails. Concurrent
receiving retries report busy without closing the original helper.

## Native exercise

`scripts/test_remote_stopped_copy.py` exercises the real CLI, outbound mTLS,
runtime delivery, worker actor, private disk, and Firecracker. Its ten checks cover:

- A genuine earlier copy-capable agent rejects stopped copy before binding an
  upload or launching a helper.
- Agent upgrade enables stopped copy on an older application runtime. The
  worker fetches the current management variant through scoped asset routes.
  Application configuration, attempt, result, and private-disk inode stay unchanged.
- Confirmed receipt replay preserves a later upload and launches no helper.
  Changed contents under the same request ID fail.
- Controller projection reconstruction preserves bindings and confirmed receipts.
- Corrupt and incomplete snapshots preserve the destination. A disconnected
  receiving request can retry with its original identity.
- Controller SIGKILL during an open upload causes helper cleanup on reconnect
  without publishing incomplete data.
- A blocked download retains scratch after helper termination while another
  helper runs. A third body is rejected. Start and removal remain fenced while
  that helper owns the disk. Scoped asset requests reject wrong identities,
  wrong digests, application authority, and closed grants.
- A duplicate receiving request cannot cancel its original helper. Changed
  input is rejected while the original remains live.
- Agent SIGKILL recovers and terminates the original helper without relaunching
  the application.
- Retained start sees the copied data and runs the entrypoint exactly once
  more. Receipt replay works against the restarted older runtime, and removal
  collects the private disk.

The driver checks actual VMM process identities and removes its owned state
only after those processes have ended. The controller launches no copy helper,
and worker execution creates no controller database.

## Portable package

The package is `.artifacts/remote-stopped-copy/cell-linux-amd64.tar.gz`, with
39,443,594 bytes.

```text
archive SHA-256: 0841db7ca61c6cc6b5f1570620135d954e9dd3489dd3eb78e0a5e019753617aa
CLI SHA-256:     0ebbcc732bc967c10ecb0866b078e8f0ae20b85e238e52322f180ddda2ce2dff
```

The genuine upgrade predecessor is
`.artifacts/remote-copy-ready/cell-linux-amd64.tar.gz`, with SHA-256
`2962bd7152337045e124bb9e532c5aa6d43ef26761cd4e06c900d4aa686ff0a3`.
Its formats are controller 29 and worker 18. Guest inputs and Firecracker are
byte-identical between these packages.

The workspace suite passes 337 tests. Clippy passes for all targets and features
with warnings denied. Package qualification runs the following checks sequentially:

| Exercise                                       | Checks |
| ---------------------------------------------- | -----: |
| Stopped remote copy and helper recovery        |     10 |
| Running remote copy and cancellation           |     10 |
| Remote live logs and exec                      |     12 |
| Local running and stopped copy                 |     12 |
| Upload identity across recovery and name reuse |      4 |
| Forward upgrade at six interruption boundaries |     30 |
| Total                                          |     78 |

The upgrade exercise includes refusal to downgrade an incompatible database.
The running-copy regression uses the genuine attachment release; the attachment
regression uses the genuine history release. Each exercises an older agent that
lacks the respective capability.

`.artifacts/remote-stopped-copy/qualify.py` runs the package checks.
`audit.py` in the same directory verifies the archive, executable, 290 frozen
source and helper files, driver hashes, six upgrade reports, recorded process
identities, and owned cleanup. Its machine-readable result is `report.json`.
All 128 recorded qualification process identities and 97 additional development
identities have ended. Temporary build and package inputs are removed, saving
about 500 MiB. The archive, genuine predecessors, frozen sources, and reports remain.
The local-copy driver records no PID list. Its cleanup is supplemented by
checking that its temporary directories and matching process arguments are gone.

Reproduce the feature exercise with:

```sh
	uv run --offline python scripts/test_remote_stopped_copy.py \
	  --archive .artifacts/remote-stopped-copy/cell-linux-amd64.tar.gz \
	  --older .artifacts/remote-copy-ready/cell-linux-amd64.tar.gz \
	  --report-dir /var/tmp/cell-remote-stopped-report \
	  --diagnostic-unjailed
```

## Limits

These exercises use one Linux kernel in diagnostic unjailed mode. They do not
qualify physical cross-host operation or production containment. Fixed expiry
and resource accounting also retain the earlier store and worker-runtime test
coverage. This package exercise verifies disconnect and crash cleanup without
waiting through a fresh five-minute expiry test.

Stable service ingress, remote volumes, drain, explicit expired-credential
recovery, and physical two-host qualification remain in the cluster checklist.
