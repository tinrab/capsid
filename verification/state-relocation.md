# Quiescent standalone state relocation

The current static archive passes ten real-KVM checks restoring a stopped
standalone node beneath a different parent on another Linux kernel. The
source state and extracted package paths are absent on the target. The driver
does not rewrite persisted metadata to substitute paths.

The source uses Btrfs; the target is an isolated NixOS QEMU VM with an ext4
writable root, nested KVM, and no host filesystem shares. The machines share
physical hardware. This qualifies a manual, fenced standalone transfer rather
than automatic failover from an unreachable source.

## Results

The final run is `.artifacts/state-relocation/native/report.json`. It verifies:

- Distinct kernel boot identities and an unused target tree before mutation.
- Refusal to export while a source VM survives its controller.
- Quiescent ownership and a durable source fence before copying.
- Receiver SIGKILL with the target fence and daemon-lock inode retained.
- A repeated transfer matching all 71 snapshot file hashes and modes.
- Original stopped instance, volume, attempt, and operation receipt identities.
- Explicit target start with the private file and named-volume contents intact.
- A new attempt with start-request replay preserving that same attempt.
- The original source root absent before copying and after target boot.
- Target writes leaving the fenced source snapshot unchanged, followed by
  confirmed cleanup of both nodes and owned transports.

The original source root is `/var/tmp/cell-xrestore-zihtz1ju`; the target root is
`/var/tmp/cell-xrestore-zihtz1ju_m`. The corresponding `state` and `node`
subdirectories therefore both move. The target boot uses its relocated
launcher, VM tools, cached images, and data. A separate SSH readback confirms
both roots are absent on the target after cleanup, and all recorded target
process identities, the interrupted receiver, and the service are gone.

All 13 recorded source and three target node processes ended, as did the
interrupted receiver and any owned client transports. The outer QEMU process
also ended. Its disk, temporary store image, and generated fixture SSH key
were removed. The source fence was removed only after target termination was
confirmed, so source cleanup could not overlap restored execution.

The runtime already derives retained resources from IDs and the configured
state root. This work adds the `--relocate` acceptance mode and qualifies that
existing behavior. It changes no Rust runtime or packaged payload. The
existing same-path mode still selects the source path as its target.

## Artifact identity

The archive is
`.artifacts/worker-options-release/cell-linux-amd64.tar.gz`, SHA-256
`456f8e8381160bcb806d3251e703a11246e17548acb408fdbe5991a43b4eb7d6`.
Its CLI SHA-256 is
`7190f26c7a2a96c068fd13b18ffdf13a7de2a14aa6abb5e769e2952d440bb20a`.
The controller and worker formats are 35 and 22. The 171 Rust files and ten
Cargo inputs match the source previously qualified with 399 tests and Clippy
with warnings denied. Those results are reused; the restore uses the actual
packaged executable and guest assets.

Driver and helper snapshots, snapshot hashes, inventories, process
observations, independent target cleanup readback, and a rerunnable audit are
retained under `.artifacts/state-relocation/`.

```sh
uv run --offline python scripts/test_cross_host_restore.py \
  --archive .artifacts/worker-options-release/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --host cell-test-vm --relocate \
  --diagnostic-unjailed --report-dir /var/tmp/cell-state-relocation-report
```

The SSH target needs Linux KVM, Python, a systemd user manager, and its own
filesystem. The driver refuses a matching source boot identity or occupied
target before target mutation. It creates and removes only token-owned
fixture paths and its service.

This exercise uses unencrypted disks and a quiescent standalone instance.
Cluster-controller endpoint changes, active declarations, uncertain remote
worker ownership, independent relocation of arbitrary installed release
histories, and external encryption or credential consumers remain open.

A subsequent [fresh installed-destination exercise](installed-state-restore.md)
passes eleven checks with the newer inventory-format-3 archive. It installs one
exact archive around the relocated state and verifies the running versioned
executable. It does not migrate an existing multi-release installation history.
