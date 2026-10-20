# Stateless capacity after worker loss

Controller schema 35 retains worker-loss incidents, replica retirement causes,
and job uncertainty markers. Worker journal 21 and registry schema 3 are
unchanged. See [the operator contract](../docs/failure.md).

A qualified communication loss retires eligible stateless replicas through the
existing retirement machinery. New replica slots can serve while old execution
still requires removal proof. Old reservations and lifecycle requests remain
owned. The existing 64-incarnation bound prevents unlimited replacement debt.
Volume-backed workloads and manually stopped services remain retained. Jobs
record an unknown outcome without turning a stale running fact into certainty.

## Native exercise

`.artifacts/worker-failure-release/native/report.json` passed seven checks using actual
worker agents, direct mTLS ingress, and Firecracker VMMs:

- Upgrading the live controller from schema 34 to 35 preserves all four VMMs,
  the publisher, volume data, replica identities, and the original job run.
- Killing the agent leaves its VMMs alive. Suspicion starts after loss of fresh
  metadata. Controller restart resets that unfinished grace period and does not
  launch early replacements.
- After the real grace period, two replacement replicas serve on the second
  worker while the old two VMMs still execute. The old replicas remain retained
  with their failure incident and pending removal.
- The volume-backed service stays on its original worker. An `on-failure` job
  becomes unknown with the same attempt and no retry. Its VMM and data remain.
- Controller SIGKILL preserves the selected replacements, original cleanup
  requests, qualified incident, and uncertain job run.
- Reconnecting the worker terminates superseded services through normal stop
  and removal proof. It keeps the volume-backed VM and its data. A running fact
  does not clear the job's unknown outcome.
- A fresh terminal worker observation finishes that original job run with one
  attempt, without creating another execution.

All 33 recorded process identities ended and the owned temporary state was
removed. This exercise uses one Linux kernel with two worker profiles in
diagnostic unjailed mode. It does not simulate VMM death by killing the agent.
The actual VMM identities are inspected independently throughout the exercise.

The genuine predecessor is the saved node-drain release, SHA-256
`8238aa1f651bca973fc10b3f92e01fa6c3ecaa5dbfa7ece7cf95cac4b744536e`.
The qualified portable executable's SHA-256 is
`21edf63597d9fb5700b59bb522b1e44358c8a4ff2d17736ea95ce2a6de976ff4`.
The exercise uses the packaged binary without an executable override.

```sh
uv run --offline python scripts/test_worker_failure.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --older .artifacts/node-drain-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-worker-failure-report \
  --diagnostic-unjailed
```

The earlier six-check development exercise remains under
`.artifacts/worker-failure/`, with its executable hash and source snapshot.

## Portable package

The static Linux amd64 archive is
`.artifacts/worker-failure-release/cell-linux-amd64.tar.gz`, 39,730,318 bytes.
Its SHA-256 is
`1c0bebe7a380eab4de93fb347269dd1ead3ff0e32aa7a4b68f283606c5e05ad7`.
Only `bin/cell` differs among the predecessor's 13 payload files. Firecracker
1.17.0, guest bundle 7, the installer, and other helpers are unchanged.

| Exercise                                                 | Checks |
| -------------------------------------------------------- | -----: |
| Live controller upgrade and worker-loss recovery         |      7 |
| Installer upgrade across all six interruption boundaries |     30 |
| Fresh package with the checkout and `/nix` hidden        |      8 |
| Total                                                    |     45 |

Installer checks use the genuine preceding archive. They verify interrupted
upgrade convergence, incompatible downgrade refusal, live VM and publisher
preservation, and cleanup. Fresh-package checks exercise actual image import,
HTTP publication, exec, logs, file copying, controller recovery, and retained
stop/start behavior.

```sh
uv run --offline python scripts/test_install.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --older .artifacts/node-drain-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-worker-failure-upgrade
uv run --offline python scripts/test_release.py \
  --archive .artifacts/worker-failure-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-worker-failure-fresh
```

All 84 recorded process identities ended. All six temporary installer units
are inactive and unloaded, and all owned runtime roots were removed. The
249 MiB temporary release input was removed; both release archives remain.
The aggregate report, rerunnable audit, logs, and 314 frozen source files are
under `.artifacts/worker-failure-release/`.

## Store and workspace checks

The workspace passed 367 tests with one existing ignored test. Four new tests
cover continuous grace and controller/boot changes, independent capacity and
cleanup ownership, volume/job/manual-stop exclusions, and repeated incidents
that reach the owned-replica bound. Projection reconstruction preserves both
qualified incidents and replica ownership.

The package reuses this Rust test evidence. All 157 workspace Rust sources and
10 Cargo inputs match that tested snapshot exactly.

All-target, all-feature Clippy passed with warnings denied. Formatting, the new
driver's Ruff checks, and all 29 protocol-version checks passed. Reports and
frozen source are under `.artifacts/worker-failure/`.

Physical-host qualification, separately enrolled proxy deployment, and the
broader pilot fault matrix remain open. These package exercises use one Linux
kernel in diagnostic unjailed mode.
