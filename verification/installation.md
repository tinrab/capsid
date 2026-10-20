# Native installation acceptance

The [standalone installer](../scripts/install.py) now ships in the native
archive with its standard-library-only verifier. The previous executable-only
installer was replaced. [Installation instructions](../docs/installation.md) cover
the selected mode, paths, activation, and upgrades.

## Qualified build

| Artifact           | Identity                                                           |
| ------------------ | ------------------------------------------------------------------ |
| Native archive     | `/var/tmp/cell-install-package-7.tar.gz`                           |
| Archive SHA-256    | `87917191616aba31730b4f3400967389d75da44bc4aa4134a71f30a76e057104` |
| Archive size       | 37,487,129 bytes                                                   |
| Static CLI archive | `/tmp/cell-install-qualified-static`                               |
| Static CLI SHA-256 | `00d8224e3858cadf1542a7d61dcfae4d8b4d32dd1bcbbaa93e40371c51310df3` |
| Normal CLI archive | `/tmp/cell-install-qualified-normal`                               |
| Normal CLI SHA-256 | `b7c4a3d572d1030a4a5ac06c778f92ecc671c310bdcecc8012b13cd5172c4c8c` |

The source passed 196 workspace tests, warning-denied Clippy, Rust and Python
formatting, Python lint, and all 24 protocol-version checks. The normal
archive matched `target/debug/cell` at qualification. Logs are
`/tmp/cell-install-final-rust-tests.log`,
`/tmp/cell-install-final-clippy.log`, and
`/tmp/cell-install-final-normal-build.log`.

## Real systemd and KVM checks

`/tmp/cell-install-user-immutable/report.json` passed 15 checks using the actual
systemd 260.5 user manager. It installs a unique temporary unit and private
paths, including a prefix containing spaces and a literal percent character.
It invokes the installer from the archive outside the checkout working
directory. It does not replace the ordinary `cell.service`.

The driver proves:

- Unit rendering is read-only; explicit installation starts the real service.
- Equivalent reinstallation preserves the controller PID.
- OCI preparation, an HTTP service, and its supervisor and publisher use the
  installed release.
- Controller upgrades retain the original VM, publisher, and held HTTP stream.
- Six actual installer terminations recover at staged archive, published
  release, committed intent, committed links, enabled unit, and ready controller
  boundaries. Abandoned staging is collected; old releases remain present.
- `cell up --user --unit NAME.service` restarts a stopped controller without
  terminating its existing workload and waits for API readiness.
- An incorrect archive hash, changed unit file, and competing installation
  fail without changing the active selection or controller.
- Concurrent equivalent installers share the selection without restarting an
  already healthy controller.
- Reusing the installed installer preserves the exact release file set and
  controller identity, including the absence of Python cache files.
- The installed service acquires and executes the pinned public Alpine image
  over HTTPS with its packaged runtime.
- A retained instance start uses the new release's supervisor, preserves its
  writable files, and confirms termination of the original VM.
- All recorded controllers, publishers, builders, supervisors, and VMMs end.

The baseline archive is `/var/tmp/cell-install-package-1.tar.gz`, SHA-256
`1f9da7fe571a20b43dc026d9d30a2c1f062035475ad51603b6a54be3ca32e2f5`.
Its CLI is the preceding static executable, SHA-256
`43e6070c6d53867d955a4b26ea0809e63e4727bd4a12df17246bb80316d71003`.
The upgraded executable adds user-manager and custom-unit support to `up`.
This is an actual executable upgrade within the existing storage format.
It does not prove a schema downgrade or rollback.

## Package regression and audit

`/tmp/cell-install-package-isolated/report.json` passed nine checks on the same
new archive. As in [package acceptance](packaging.md), it hides the checkout
and Nix store in private mount namespaces. It verifies exact files and static
executables, OCI preparation, HTTP readiness and publication, exec, logs,
copy, controller recovery, retained start, HTTPS acquisition, and cleanup.

The combined audit covers 24 completed checks and 30 unique recorded process
identities, all ended. Both passing reports have a null retained state root
and no cleanup error. The audit checks current driver, installer, executable,
and both input archive hashes. Its retained result is
`/tmp/cell-install-current-audit.json`.

```sh
uv run --no-project scripts/test_install.py \
	--archive /var/tmp/cell-install-package-7.tar.gz \
	--older /var/tmp/cell-install-package-1.tar.gz \
	--reference docker.io/library/alpine@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8 \
	--report-dir /tmp/cell-install-new-report
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-install-current-manifest.json \
	--output /tmp/cell-install-current-audit.json
```

Use a fresh test report directory. The driver removes its own service links
and stops its unit after workload cleanup. Old archives remain unchanged.

## Review findings

The initial run could not read the managed controller's `/proc/PID/exe` link
across the session's user-namespace restriction. Activation now verifies its
readable command line, the manager's PID, Unix peer credentials, and API health.
The installer persists an invocation receipt but also recognizes a healthy
controller started independently by `up`.

Rapid interruption tests reached systemd's start-rate limit. Explicit operator
activation now resets the prior failure before start or restart. Automatic
restart policy remains unchanged. The rate-limit failure also exposed a test
teardown gap: stopping the controller deliberately left its workload alive.
The corrected teardown restarts the owned service for workload removal before
disabling it. The earlier workload was removed separately; its cleanup receipt
is `/tmp/cell-install-failure-cleanup.json`.

Failed runs remain at `/tmp/cell-install-real-user`,
`/tmp/cell-install-peer-recovery`, and `/tmp/cell-install-user-qualified`.
Their archived drivers match their recorded hashes. All recorded processes
have ended, and their units are stopped and unlinked. They are excluded from
passing counts. The preceding 13-check report at `/tmp/cell-install-user-final`
also remains separate from the final 24 checks.

## Remaining qualification

These are real local diagnostic user-service and KVM checks. They do not
qualify a separate machine, logout of the last user session, host reboot,
system-manager installation, jailed containment, general schema rollback,
or additional client operating systems. The test does not change login
lingering policy. Those boundaries remain explicit in the plan and user guide.
