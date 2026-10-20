# Packaged worker service qualification

This page records the first default-worker service release. The subsequent
[worker configuration release](worker-configuration.md) qualifies persistent
labels, ingress, worker upgrades, and recoverable profile changes.

The native archive now installs an already-enrolled worker as a persistent
systemd user service with `--role worker`. The installer retains the existing
controller defaults, record format, and unit text. It binds worker readiness
to the selected executable and the actual agent process, start ticks, and
kernel boot ID. Saved state from another process or boot never counts as
ready. Starting and unavailable agents do not count as ready.

Local service activation and controller connectivity are separate. A live
agent reporting disconnection can still be installed. The operator inspects
`cell node status` and `cell cluster nodes` for connectivity.

## Qualified archive

| Artifact                           | Identity                                                           |
| ---------------------------------- | ------------------------------------------------------------------ |
| Archive                            | `.artifacts/worker-service-release/cell-linux-amd64.tar.gz`        |
| Archive SHA-256                    | `7c4fba2fdeb52a2c5c22508c4bbdce18c1c8afbf8380e8ea6cc4cc3de518a1cd` |
| Archive size                       | 40,299,529 bytes                                                   |
| Packaged CLI SHA-256               | `7190f26c7a2a96c068fd13b18ffdf13a7de2a14aa6abb5e769e2952d440bb20a` |
| Controller / worker state versions | 35 / 22                                                            |
| Installer roles                    | controller, worker                                                 |

The CLI, VM tools, guest images, and protocol versions match the preceding
proxy release. Among the 13 payload files, only `libexec/install.py` and
`libexec/release_bundle.py` changed. The manifest adds `service_roles`;
older manifests imply controller-only installation. Selecting such an archive
for an installed worker fails before selection, unit, or active-process changes.

## Results

The archive passed 66 checks:

| Exercise                                                            | Checks |
| ------------------------------------------------------------------- | -----: |
| Installed worker, cross-kernel cluster, and automatic boot recovery |     12 |
| Controller upgrade and all six installer interruption boundaries    |     30 |
| Fresh execution with the checkout and Nix store hidden              |      8 |
| Compatibility, SQLite WAL, role rejection, and worker unit preview  |     16 |

The worker exercise uses a host controller and an isolated NixOS worker VM
with nested KVM and no host filesystem shares. A repeated equivalent install
retains the same worker PID, systemd invocation, and running application VM.
An archive without worker-service support is refused without changing the
installation record, current link, unit text, or worker PID. Systemd restarts
a SIGKILLed agent while its application VM keeps running.

Manual scaling and controller SIGKILL retain execution across both kernels.
An explicit worker service stop preserves execution until reconnection can
confirm scale-to-zero cleanup. A hard reset changes the worker kernel's boot
ID. Its installed unit starts automatically with the lingering user manager;
the driver does not issue a worker start after reboot. The same node returns,
reports an unknown interrupted outcome, and retains the private disk. An
explicit restart creates a new attempt, preserves flushed files, and produces
exactly one additional launch marker. Confirmed removal deletes the disk.

All 11 local and ten remote process records from the worker run ended.
Independent SSH readback found no live recorded remote processes or worker
units. The owned QEMU VM ended, and its disk, temporary store image, and fixture
keys were removed. The installer and fresh-package drivers separately record
their process and unit cleanup.

All four existing controller unit variants render byte-identically to the
preceding installer. Controller installation upgrades from the genuine saved
worker-failure archive, using its older worker format to exercise downgrade
refusal. All six interruption boundaries pass. Worker-role input checks also
reject proxy-role metadata and controller state before creating a prefix.
These are deliberately invalid private fixture inputs, not forged credentials
used for cluster authentication.

The 171 Rust files and ten Cargo inputs match the source that passed 399 Rust
tests and Clippy with warnings denied. Those results are reused. The newly
packaged Python installer and verifier are exercised through the native
archive. Python lint, formatting, and the 32 protocol declarations pass.

## Repeat the worker exercise

Provide an owned qualification VM, live ownership manifest, pinned SSH
configuration, and controller private address as described in
[worker-host reset qualification](cluster-pilot.md#worker-host-hard-reset):

```sh
uv run --offline python scripts/test_cluster_hosts.py \
  --archive .artifacts/worker-service-release/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --worker-host cell-test-worker \
  --controller-endpoint 192.168.1.3:9443 --topology virtual \
  --worker-vm-inputs /path/to/live-vm-inputs.json --worker-install \
  --legacy-archive .artifacts/proxy-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-installed-worker-report --diagnostic-unjailed
```

Reports, driver snapshots, process observations, source hashes, and the
rerunnable audit are retained under `.artifacts/worker-service-release/`.
This qualifies the default worker configuration in diagnostic user-service
mode. Persistent label and ingress configuration, worker-specific upgrade
interruptions, last-session logout, independently powered hosts, and unflushed
storage failure remain open.
