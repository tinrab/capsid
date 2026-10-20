# Cold restore and durable recovery fence

The schema-24 native package passes ten real-KVM restore checks, 13 installer
compatibility checks, and ten forward-upgrade checks against the genuine
schema-23 predecessor. All 228 Rust tests pass, including three recovery-fence
regressions. Clippy passes for all targets and features with warnings denied.

## Restore behavior

`scripts/test_cold_restore.py` creates its own temporary native node, imports an
OCI layout, and runs a real application with a named volume. It writes `v1`
values to both the private instance filesystem and the volume, flushes them,
stops execution, and snapshots the whole regular-file state. All 49 copied files
match their source checksums.

It then restarts the original instance, writes `v2` values, and stops only the
controller. The pre-restore inventory rejects replacement while the later VM
remains alive and leaves the database and backup unchanged. The controller
adopts that same VM before explicitly stopping it.

The durable fence blocks startup with a valid database. A separate restoring
process then holds the daemon lock and partially replaces the database. The
test kills that process with SIGKILL and confirms its death. The native daemon
still refuses startup because `recovery.json` remains, and it leaves the partial
database untouched. Thus refusal precedes opening a state database.

The test restores the snapshot while retaining the original daemon-lock inode,
checks every restored byte, removes the fence only after verification, and
restarts the node. Replaying the backed-up creation request preserves its
original stopped attempt. Explicit start boots from restored immutable image
content and reads the original `v1` private and volume data, with the same
instance and volume identities.

The baseline manual restore passed eight checks with the schema-23 package.
Adding the fence assertion against that package failed because it attempted
startup without honoring the marker. The baseline and failure reports retain
the driver sources actually used. Their temporary files were removed only
after confirming recorded execution had ended.

## Retained artifact and reports

The archive is `.artifacts/recovery-fence-ready/cell-linux-amd64.tar.gz`,
37,586,224 bytes, SHA-256
`5fdfb87ff9390196a3fa30701adfa9e735cead01600d0316e7b05f73910e1105`.
Its static executable SHA-256 is
`2d622f64d71b827c732aa1e7c1e635299f532b19850360cd054028476cdc353d`.
The guest, builder, and Firecracker inputs are unchanged from the
[platform-selection release](platform-selection.md). Controller format advances
from 23 to 24 to fence earlier readers; worker format remains 9.

| Check                                                      | Result                                  | Evidence under `.artifacts/recovery-fence-ready` |
| ---------------------------------------------------------- | --------------------------------------- | ------------------------------------------------ |
| Workspace tests                                            | 228 passed                              | `workspace-tests.log`                            |
| Clippy                                                     | Passed                                  | `clippy.log`                                     |
| Cold restore and durable fence                             | Ten passed, 19 ended process identities | `cold-restore/report.json`                       |
| Installer state-format checks                              | 13 passed                               | `formats.json`                                   |
| Genuine forward upgrade and incompatible downgrade refusal | Ten passed                              | `upgrade/report.json`                            |

The upgrade run exercises interruption at `archive_staged`, existing VM and
stream retention, retained starts, installer retries, and pre-selection downgrade
refusal. The previous schema-22 to schema-23 release retains its own
[six-boundary evidence](platform-selection.md); those six tests were not repeated
for this smaller startup-fence change.

The original schema-23 endurance run was interrupted after confirming a
retention lookup regression. A [new package and recovery inventory](recovery-inventory.md)
add the index and begin a fresh 1,000-cycle run. Both runs retain their own
executable identities. Its
[execution status](endurance.md) must be checked before claiming that gate.

## Reproduce

```sh
uv run python scripts/test_cold_restore.py \
  --archive .artifacts/recovery-fence-ready/cell-linux-amd64.tar.gz \
  --diagnostic-unjailed --report-dir /var/tmp/cell-cold-restore-evidence
uv run python scripts/test_install_formats.py \
  --archive .artifacts/recovery-fence-ready/cell-linux-amd64.tar.gz
uv run python scripts/test_install.py \
  --archive .artifacts/recovery-fence-ready/cell-linux-amd64.tar.gz \
  --older .artifacts/platform-ready/cell-linux-amd64.tar.gz \
  --upgrade-boundary archive_staged --report-dir /var/tmp/cell-fence-upgrade-evidence
```

These are diagnostic results on one Linux host. The exercise has an independent
node observer and explicit application identities; it is not an automatic
inventory tool for arbitrary damaged nodes. The [operational contract](../docs/backup.md)
requires stopped execution, complete snapshots, and matching state paths. Online
controller-only recovery, uncertain workers, cross-host restoration, encryption
key management, and backup orchestration remain unqualified.
