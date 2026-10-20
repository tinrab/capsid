# v0.1 alpha release checklist

The application runner is implemented, but v0.1 is not ready to ship yet.
The review at commit `8011465` on October 20, 2026 confirmed two gaps: a fresh
tracked checkout cannot build, and plain `cell run IMAGE` fails under the
supported unprivileged profile. Fix those and finish the release handoff before
adding more runtime features.

The target remains the [first alpha contract](docs/alpha.md): Linux x86-64 with
KVM, one trusted operating team, OCI applications in Firecracker microVMs,
local services and jobs, persistent local volumes, and SSH control of owned
servers. Cluster placement and proxy networking remain an experimental preview.
The broader [original idea](docs/idea.md) stays in [plan.md](plan.md).

## Verified baseline

The retained [alpha.3 candidate](verification/alpha-native.md) passes 105 native
checks across eight drivers. Its archive and recorded source identities passed
the evidence audit at the reviewed commit, including persistent storage. Source
checks record 459 passing Rust tests, one ignored native test, five installer
bootstrap tests, and three scratch-placement tests. Clippy passes.

- [x] Package the CLI, Firecracker, guest kernel, agent, builder, formatter, and trust roots. Install and upgrade a real diagnostic user service; run without Rust, Nix, or a checkout on the destination.
- [x] Run supported OCI images with automatic preparation and caching. Exercise application output, exit status, logs, interactive exec, file copy, stop/start, and removal with explicit isolated networking.
- [x] Verify persistent volumes on this host's Btrfs filesystem, including data retention, exclusive attachment, read-only mounts, non-root ownership, eight-volume remounting, and safe removal-request replay after name reuse.
- [x] Deploy declarative services and jobs. Verify readiness, scaling, failed-update capacity preservation, bounded retries, retained results, and explicit handling of unknown outcomes.
- [x] Repeat application and job workflows over SSH with local forwarding, host-key verification, reconnects, and no local KVM requirement for the client.
- [x] Exercise controller, workers, and proxy on this machine with actual authenticated traffic, capacity rejection, placement, and reconnection. Record the shared-kernel and shared-hardware limits.

These results qualify that artifact within its recorded scope. They do not prove
that a clean source checkout builds or that untested CLI defaults work.

## 1. Fix before the next candidate

- [ ] Make the source checkout self-contained. [Cargo.toml](Cargo.toml) patches `oci-spec` to `thirdparty/oci-spec`, but that crate has no tracked files and is excluded by [.gitignore](.gitignore). A checkout extracted from `git archive HEAD` fails `cargo check --offline --locked -p cell-cli` on the missing `oci-spec` patch. Track the required patched source or provide a pinned, reproducible alternative, with its provenance and patch notes. Keep the existing tar patch and include patched dependencies in source identity records. Verify from a fresh tracked checkout, without copying ignored files from this machine. Use the host Rust toolchain.
- [ ] Make plain `cell run IMAGE` work with the supported installation profile. The CLI defaults to public egress, while the documented diagnostic user service lacks the required networking capabilities. The packaged CLI returned exit 1 with a capability error in the review; the same command with `--egress none` returned exit 0 and the expected output. Choose a deliberate profile default, preserve `CELL_EGRESS` and explicit policy selection, and keep unsupported explicit public requests actionable. Add acceptance from a real installed user service with no `CELL_EGRESS` and no `--egress` flag. Keep local and SSH context behavior consistent.

## 2. Finish the handoff

- [ ] Ship the existing pinned service and job examples and a short quickstart with the archive. The current payload omits examples and documentation, while the README deploy commands require a checkout. Include the new files in manifest verification and exercise their installed paths outside the checkout. Update the operator guide and alpha contract to reflect completed storage acceptance and the selected networking default; the operator guide still calls volume qualification deferred.
- [ ] Finish release metadata and attribution. The repository has no root project license or Cargo license metadata, and the archive has no license or notice files. Record the intended project license and inventory the bundled components and their provenance. Include the applicable license and notice material in the release; Firecracker's provided `LICENSE`, `NOTICE`, and `THIRD-PARTY` files are already installed by [flake.nix](flake.nix) but are omitted by the packager. Verify these files as part of the archive manifest.
- [ ] Add source-only CI from a fresh checkout using the documented host Rust toolchain, locked Nix development tools, and `uv`. Run `scripts/dev.py --tier source`, including the documented minimum Rust version or an explicitly revised minimum. There is currently no project CI configuration. Keep KVM acceptance an explicit separate run on the available machine; a new physical host is not required for this task.
- [ ] Prepare a release handoff with a versioned archive, checksum, release notes, source revision, and a compact acceptance summary. The current download and evidence links point into ignored `.artifacts/` workspace storage. Choose durable release locations and update user-facing links when assets are available. Keep credentials, workload state, and temporary test data out of the release.

## 3. Freeze and validate once

Implement the remaining fixes as one coherent batch, then qualify the final
candidate. Preserve alpha.3 and its existing evidence. Documentation-only edits
need documentation checks; they do not require repeating every native driver.

- [ ] Choose the next release version before building. Run the source tier against the final source from a clean checkout, then build and identify the exact archive. Include regressions for the missing source dependency, the default run command, and the new packaged files.
- [ ] Run `scripts/test_alpha_candidate.py` against that archive on `/var/tmp`, including persistent storage, installed applications, jobs, volumes, compatibility, SSH, upgrades, and bounded worker behavior. Use a genuine retained predecessor for the upgrade and incompatible downgrade checks. Run `scripts/audit_alpha_report.py --require-persistent-storage --verify-source` against the resulting report. Record ignored tests and any limits separately; keep failures and historical results intact.
- [ ] Have another operator follow [the operator checklist](docs/alpha-operator-check.md), install the final candidate, run an application, and diagnose one failed launch. Record the exact archive, commands, diagnosis, documentation corrections, and cleanup. This remains unverified. Another AI run does not satisfy it; a second dedicated physical host is not required.
- [ ] Close the v0.1 alpha release after these checks pass. Make the selected release tag, downloadable archive, checksum, notes, and source/evidence links agree. Keep trusted-workload limits and the experimental cluster status visible. Mark publication complete only when the release assets are actually available.

## Keep outside this release

Privileged jailer qualification, additional physical hosts, storage-stress and
durability-fault qualification, and host filesystem remediation remain deferred
as requested. Normal local persistent-storage acceptance is already complete.

The full cluster pilot, HA, replicated storage, dynamic shared workspaces,
ngrok-style public tunnels, snapshots, autoscaling, GPUs, other architectures,
private-registry authentication, Dockerfile builds, and alternative runtimes
remain in [plan.md](plan.md). None is needed to finish the current alpha scope.
