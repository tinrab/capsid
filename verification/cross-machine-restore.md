# Cold restoration on another Linux machine

This page records the earlier same-path transfer. The current archive also
passes [standalone tree relocation](state-relocation.md), with different state
and package paths and the original source root absent on the target.

The schema-25 native archive passes nine real-KVM restore checks between the
host and an isolated QEMU Linux node. The machines have independent kernels,
boot identities, and filesystems, while sharing one physical computer. The
source uses Btrfs; the target's writable root uses ext4. This qualifies a manual
cold transfer with unchanged absolute state and release paths.

The source runs an application with a private filesystem and named volume,
writes and flushes distinct values to both, and stops only its controller.
Export refuses the surviving execution without changing ownership records or
killing the VM. The controller adopts that same VM and explicitly stops it.
Committed termination proof and passive offline inventory precede creation of
the durable source fence.

The target gets its own daemon lock and recovery fence before receiving data.
The test kills the receiving process with SIGKILL after a read-only file has
been copied. The fence survives, the lock becomes available, and a repeated
transfer replaces partial and read-only files. All 71 snapshot files match the
source hashes and modes. The target lock inode remains unchanged.

After byte verification and a quiescent inventory, the test clears the target
fence and activates a real user service. The original instance, stopped attempt,
named-volume identity, and create/stop receipts are retained. Replaying those
requests leaves the instance stopped. An explicit start creates a new attempt,
reads the original private and volume data, and retains that same attempt when
its start request is retried.

The target then writes new values. Every file in the fenced source snapshot
still matches its original hash and mode. The source fence remains present until
target termination and cleanup are confirmed.

## Evidence

The archive is `.artifacts/recovery-authority-ready/cell-linux-amd64.tar.gz`,
SHA-256 `dbbe7fb241571867a25a3bee00ab2f51e1a5525b3f290704a4e60e639ae617d2`.
The executable SHA-256 is
`5a2861cf319b76fb0ecfda870dda7b80ab770c2f9f6a2bb4af96bacfd9672bc3`.
No executable override is used.

Evidence is under `.artifacts/recovery-authority-ready/cross-host-ready`:

| Artifact                | Result                                                                            |
| ----------------------- | --------------------------------------------------------------------------------- |
| `report.json`           | Nine checks, 71 file hashes and modes, original identities, and restored instance |
| `driver.py`, `node.py`  | Exact client and server helper code used                                          |
| `cleanup-readback.json` | Independent target readback after owned state removal                             |

All 13 recorded source process identities and all three recorded target node
process identities ended. The receiving process also ended. Both test trees were
removed. After final readback, the outer QEMU VM exited and its private disks,
temporary files, and generated SSH client key were removed. Earlier failed trials
retain their own code snapshots and reports; their state was removed after
process verification.

The test uses unencrypted local disks. External SSH configuration remains outside
the snapshot and is absent on the target. Client contexts are excluded. External
registry credentials, deployment secrets, and externally managed encryption keys
need separate protected backup and restoration; this test does not exercise
their consumers.

Preserve absolute state and release paths. Relocation, automatic restore from an
unreachable source with uncertain execution, live memory migration, and
independent physical-host failure remain separate work. These helper scripts are
acceptance infrastructure for owned test directories, not a product backup
command.

## Repeat

Prepare an independent Linux x86-64 SSH node with KVM, Python, a real systemd
user manager, and lingering. The [isolated VM configuration](remote-node-vm.md)
provides the tested target. On the source Linux machine, run:

```sh
uv run python scripts/test_cross_host_restore.py \
  --archive .artifacts/recovery-authority-ready/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --host cell-qualified-vm \
  --diagnostic-unjailed --report-dir /var/tmp/cell-cross-restore-evidence
```

The driver creates its own private source directory. The server helper accepts
only its matching fixture prefix and ownership token. It refuses an occupied
target directory, preserves recovery ownership while copying, and limits cleanup
to the test's own service and files.
