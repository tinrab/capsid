# Persistent worker configuration qualification

The archive installer now persists placement labels and direct ingress with
`--label KEY=VALUE` and `--ingress-endpoint IP:PORT`. An installed worker changes
those settings only with explicit `--reconfigure`. Its service identity,
manager scope, paths, and host tool path remain fixed.

Reconfiguration records the prior profile until the target agent is ready.
Readiness checks its full command line, process start ticks, kernel boot ID,
and local agent state. An equivalent label order adopts the running agent;
a changed profile restarts the agent while its application VM keeps running.
An interrupted operation accepts a retry of its target or an explicit return
to its exact prior profile. A third target is refused until that transition
finishes. This allows rollback when a valid ingress address cannot be bound.

## Qualified archive

| Artifact                       | Identity                                                           |
| ------------------------------ | ------------------------------------------------------------------ |
| Archive                        | `.artifacts/worker-options-release/cell-linux-amd64.tar.gz`        |
| Archive SHA-256                | `456f8e8381160bcb806d3251e703a11246e17548acb408fdbe5991a43b4eb7d6` |
| Archive size                   | 40,304,119 bytes                                                   |
| CLI SHA-256                    | `7190f26c7a2a96c068fd13b18ffdf13a7de2a14aa6abb5e769e2952d440bb20a` |
| Controller / worker formats    | 35 / 22                                                            |
| Worker service options version | 1                                                                  |

The preceding worker archive is the genuinely qualified default-worker release
with SHA-256
`7c4fba2fdeb52a2c5c22508c4bbdce18c1c8afbf8380e8ea6cc4cc3de518a1cd`.
The runtime executable, VM tools, guest images, and protocol declarations are
unchanged. Only the packaged installer and verifier differ among the 13 payload
files. The manifest adds `worker_service_options_version`; its absence means
that the release cannot preserve a configured worker service.

## Results

The final archive passed 84 checks:

| Exercise                                                                     | Checks |
| ---------------------------------------------------------------------------- | -----: |
| Genuine worker upgrade, profile changes, interruption recovery, and rollback |     14 |
| Installed profile across independent kernels and automatic reboot recovery   |     12 |
| Controller upgrade through all six installer interruption boundaries         |     30 |
| Fresh execution with the checkout and Nix store hidden                       |      8 |
| Compatibility, WAL, role guards, labels, ingress, and unit preview           |     20 |

The configuration driver starts with the preceding worker release and a real
application VM. Upgrading its agent retains the VM PID and start ticks, attempt,
private-disk inode, single launch marker, and old release dependencies. It
then kills and retries the installer at each of the six boundaries while
changing labels and ingress. Every retry converges, with the same application
execution and disk. At the final readiness boundary, retry also retains the
new agent PID and systemd invocation.

Other cases verify that a profile change requires explicit reconfiguration,
a conflicting target cannot replace an unfinished transition, immutable tool
paths cannot change, and an old installer release cannot silently drop the
profile. A real occupied ingress port causes activation failure. Returning to
the previous profile restores agent operation while retaining the VM and disk.
Confirmed stop and removal then terminate that VM and remove its private disk.

Labels include spaces, `$`, `%`, quotes, backslashes, and a release-shaped
pathname. The unit ownership parser now reads the executable only from the
anchored `ExecStart` command, so a legitimate label cannot masquerade as a
second release reference. Reinstall and all interruption cases exercise this
regression through actual generated units.

The separate host/VM exercise installs a profile with the same special
characters and an IPv6 loopback ingress endpoint. It verifies those exact
values in controller observations and uses the labels for placement on both
kernels. Equivalent reinstall, automatic agent restart, controller outage,
manual scaling, and worker reconnection retain execution. After a worker-kernel
hard reset, the enabled unit starts automatically and advertises the persisted
labels and ingress again. The test does not manually start the agent after
reboot. The advertised loopback endpoint is a configuration test; it does not
claim application ingress across the VM's NAT boundary.

Input checks reject duplicate labels, empty values, invalid keys, excess labels,
UTF-8 byte-limit violations, control characters, and worker-only options on a
controller. Ingress checks reject DNS names, public and unspecified addresses,
link-local addresses, invalid bracket forms, and invalid ports. A unit preview
canonicalizes IPv6 and sorts labels without creating an installation.

Two earlier package revisions and their passing reports remain under
`.artifacts/worker-options-release/before-*`. Review of those revisions found
the missing rollback path and release-shaped label collision. Only the final
84 checks qualify the archive above. Their private runtime trees and all
recorded processes were also removed; earlier passing checks are not counted
again.

The 171 Rust source files and ten Cargo inputs match the source that passed
399 Rust tests and Clippy with warnings denied. Those results are reused.
The installer, verifier, and acceptance drivers pass Python lint and formatting.
All 32 generated Rust protocol declarations still match their sources.

## Repeat the checks

```sh
uv run --offline python scripts/test_worker_configuration.py \
  --archive .artifacts/worker-options-release/cell-linux-amd64.tar.gz \
  --older .artifacts/worker-service-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-worker-config-report --diagnostic-unjailed
```

For cross-kernel boot recovery, add `--worker-profile /path/to/profile.json`
to the [installed-worker acceptance command](worker-installation.md#repeat-the-worker-exercise).
The profile contains a `labels` string map and an `ingress_endpoint` string.
The qualified profile is retained in
`.artifacts/worker-options-release/worker-profile.json`.

Source snapshots, driver hashes, process observations, independent SSH cleanup
readback, and the rerunnable audit are retained under
`.artifacts/worker-options-release/`. All owned application and agent processes,
worker units, QEMU processes, temporary disks, store images, and fixture keys
were removed. These checks use diagnostic user services. Physical-host and
unflushed-storage qualification remain open.
