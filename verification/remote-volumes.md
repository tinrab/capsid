# Worker-owned volume qualification

The development CLI supports `cell volume create NAME --node NODE_ID --size SIZE`,
explicit remote runs with mounts, and cluster service placement pinned to the
volume's owner. Formatting and deletion run on that worker using the existing
formatter, disk leases, and publication proof. The controller retains request
bindings, allocation identity, and removal receipts. It never opens the remote
backing path.

Each worker accepts a bounded complete catalogue over the authenticated
execution poll. The catalogue has an independent lifetime from VM commands.
Worker journal 21 retains both the accepted catalogue and mutable provisioning
facts. Startup refuses a missing projection or unknown volume directory.
Catalogue updates cannot omit an accepted identity, change its allocation or
node, rewind a ready allocation to creating, or resurrect removed storage.
Controller schema 33 prevents earlier readers from ignoring ownership.

The agent advertises volume capability 1. A controller enables the extension
through an optional heartbeat acknowledgement only after that advertisement.
The agent omits volume poll fields against a preceding controller, preserving
ordinary execution. Workers also validate that a running command's mounts refer
to ready allocations in their own accepted catalogue. Formatting reservations
share final worker admission with application and management work.

## Native exercise

`.artifacts/remote-volumes-release/native/report.json` passed nine checks using two
worker agents, actual mTLS connections, formatter processes, and Firecracker
VMs on one Linux kernel in diagnostic unjailed mode:

- A new worker runs an ordinary VM against the genuine preceding controller.
- Controller upgrade preserves that VM and enables volume negotiation.
- A preceding enrolled worker upgrades its journal from 20 to 21 while retaining
  the same VM and private data. The older agent then refuses journal 21 before
  changing execution. The worker cannot receive volume creation before upgrade.
- Provisioning happens only on the owning worker. Request replay retains the
  allocation and rejects a changed node.
- A different worker cannot mount the disk. Guest writes succeed and retained
  references block deletion.
- Agent and controller SIGKILL preserve the same attempt, disk inode, and data.
- Instance removal preserves data for a replacement instance.
- A cluster service selects the storage owner among two online workers.
- Deletion stays pending through controller loss while the owning agent is
  stopped, then completes after reconnect. Name reuse gets a new empty disk;
  the original creation request cannot recreate removed storage.

The report records 37 process identities. Independent inspection confirmed all
had ended and the owned temporary root had been removed. Earlier driver trials
and the initial eight-check development run remain under
`.artifacts/volume-location/`, with their cleanup reports.

This exercise uses the exact portable executable, with no development override.
The genuine predecessor is the saved ingress archive with controller schema 32
and worker journal 20, SHA-256
`ecde235747d3d471bd9d0efaa849ea7ee313f323ca7a456b8afe276bc755b2c9`.

Reproduce with:

```sh
uv run --offline python scripts/test_remote_volumes.py \
  --archive .artifacts/remote-volumes-release/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-ingress/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-volume-report \
  --diagnostic-unjailed
```

## Portable package

The archive is `.artifacts/remote-volumes-release/cell-linux-amd64.tar.gz`, with
39,643,947 bytes. It declares controller schema 33 and worker journal 21.

```text
archive SHA-256: 60b1a4c1c98454f51a6e52ca69cab1cdb9b2d5752f8d671ddfb70d70f8730846
CLI SHA-256:     43e8ef01cfe8a6fb9c8ecb4d08a60a6c2ee2d87a9e8b384212253efc98b4282a
```

Only `bin/cell` differs among the 13 payload files compared with the predecessor.
Firecracker 1.17.0, guest inputs, installer, and packaged helpers are unchanged.

| Exercise                                                            | Checks |
| ------------------------------------------------------------------- | -----: |
| Worker volumes, mixed versions, live journal upgrade, and placement |      9 |
| Interrupted installation at all six forward upgrade boundaries      |     30 |
| Fresh package with the checkout and `/nix` hidden                   |      8 |
| Total                                                               |     47 |

The installation cases preserve a real older VM, publisher, and captured stream
through interruption and retry. Fresh-package checks execute OCI preparation,
HTTP publication, exec, logs, copy, controller recovery, and retained start with
the packaged runtime dependencies. Reports are under
`.artifacts/remote-volumes-release/`. All 88 unique recorded process identities
ended. The six temporary installation units are absent and inactive; owned test
state and the temporary unpacked release input were removed. The archive and
source snapshot remain for reproduction.

Reproduce the installation and isolated fresh-package checks with:

```sh
uv run --offline python scripts/test_install.py \
  --archive .artifacts/remote-volumes-release/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-ingress/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-volume-install-report
uv run --offline python scripts/test_release.py \
  --archive .artifacts/remote-volumes-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-volume-fresh-report
```

## Scope

The saved workspace run passed 358 tests with one existing ignored test.
All-target, all-feature Clippy passed with warnings denied. Formatting, Ruff,
and all 29 protocol-version consistency checks passed. Logs are under
`.artifacts/volume-location/`. One preceding parallel run hit the existing
credential fixture's close-and-rebind port race, returning `AddrInUse` before
the recovery test ran. Its log is retained as `remote-tests-port-conflict.log`.
The final run uses `-- --test-threads=1` and includes that recovery test.
This package reuses that evidence after checking all 151 workspace Rust files
and their Cargo inputs against the saved hashes. No Rust source changed during
portable qualification.

The initial catalogue retains 256 volume identities per worker, including
removed records. It refuses new allocation at the limit. Mounts remain fixed
before boot and exclusive, including read-only attachments. This adds neither
shared workspaces nor storage replication. Remote inspection reports unknown
lease ownership; the owning worker's locks still enforce attachment and deletion.
Physical-host qualification and the broader cluster fault matrix remain open.
