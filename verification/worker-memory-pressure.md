# Worker memory pressure and kernel OOM

The retained quiet-supervisor archive passes 20 cross-kernel diagnostic checks,
including three new memory-pressure checks. No runtime Rust code or archive
payload changed for this exercise. The archive SHA-256 is
`abd9ac1a80108019258e6e02ea794cf7ec64bf9f7c09b7d1a149c2e3d184f470`.

A disposable 4 GiB NixOS worker VM runs the enrolled worker agent and a real
Firecracker application. The stress helper verifies the owned VM identity,
virtualization, memory size, and absence of swap before allocating and touching
memory. It sets its own `oom_score_adj` to 1000 and holds 2,650,800,128 bytes.
Recorded available memory falls from 3,178,987,520 to 532,529,152 bytes.
While the allocation remains held, the other worker boots an application and
executes a command successfully.

After an explicit trigger, further allocation causes a real kernel OOM.
The kernel `oom_kill` counter rises from zero to one. The stress unit reports
`Result=oom-kill`, `ExecMainCode=2`, and `ExecMainStatus=9`. The original worker
agent and application VMM retain their process identities; the application
still executes a command and reads its private file. Both workers then finish
stop and removal. Independent SSH readback finds no owned processes, worker
roots, transient worker or pressure units, or host filesystem shares. The outer
VM ends, and its disks, temporary store image, and fixture keys are removed.

The other seventeen checks cover lost client and worker replies, controller
loss and reconnect, real worker-state ENOSPC with quiet-VM survival, flushed
private-data retention, and stale observations. Disk and memory pressure occur
sequentially. Both worker kernels run on the same physical computer, using
explicit diagnostic unjailed execution. This does not qualify arbitrary OOM
victims, simultaneous disk and memory exhaustion, physical hosts, or production
containment. Further storage-dependent qualification is deferred at the user's
request.

Evidence is retained in `.artifacts/worker-memory-pressure/`. The native report,
VM metadata, independent cleanup readback, and frozen helper bytes describe the
completed run. Audit those records without starting another VM:

```sh
python3 .artifacts/worker-memory-pressure/audit.py
```

The reusable driver option is `--worker-memory-pressure PATH`, where `PATH`
identifies the live owned VM metadata. The helper refuses ordinary hosts.

A later driver review found a startup race before the helper publishes its
first status record. The readiness callback now waits on an explicit null state
and still rejects malformed published records. Four deterministic checks in
`.artifacts/memory-pressure-startup/check.py` exercise the actual producer and
callback using RAM-backed scratch storage and a substituted systemd status
command. They pass without starting another VM. The retained 20-check run uses
the earlier frozen driver; the runtime archive is unchanged.
