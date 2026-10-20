# Native release refresh

The subsequent [platform-selection release](platform-selection.md) uses this
retained archive as its genuine predecessor and completes all six forward
upgrade interruption points. The results below describe this earlier build.

This refresh fixes installed launcher resolution and rejects incompatible
database formats before changing release selection or restarting the service.
`cell version --json` reports the actual executable's supported formats.
The package builder records that declaration in `release.json`.

## Retained artifact

| Artifact                    | Value                                                              |
| --------------------------- | ------------------------------------------------------------------ |
| Archive                     | `.artifacts/native-ready/cell-linux-amd64.tar.gz`                  |
| Archive bytes               | 37,560,247                                                         |
| Archive SHA-256             | `19d339af113d5a7c108902c7903f57ccd67a260bbb7933c498bac4d151ddea23` |
| Static CLI SHA-256          | `3de245c6d93ab602c6f2b73b20f2df1f236836d1c3b5d7d9c27848d9d94d5452` |
| Controller database version | 22                                                                 |
| Worker database version     | 9                                                                  |
| Firecracker and jailer      | 1.17.0                                                             |

The ignored `.artifacts/native-ready` directory retains the archive, build
logs, reports, and verification driver snapshots. Earlier `/tmp` and `/var/tmp`
artifacts were deleted to reclaim disk space. Older verification documents
describe historical runs whose temporary artifacts are no longer retained.

## Verification

The rebuilt workspace passed 219 Rust tests and Clippy with warnings denied.
Rust formatting, Python lint and formatting for the five changed packaging and
installer scripts, all 25 protocol-version checks, and diff whitespace checks
passed. Build logs are `rust.log`, `clippy.log`, and `native-build.log` below
`.artifacts/native-ready`.

`reports/formats.json` records 13 passing compatibility checks against the
archive above. They cover committed WAL versions, controller and worker
version rejection, malformed databases, symlinks, invalid manifest declarations,
legacy archive handling, and resumable initialization at version zero.
The packaged installer rejects future formats without changing the current
link, installation receipt, unit file, or database and WAL bytes.

The same driver starts a real idle controller through the installed
`bin/cell-node` link with only the installation prefix in `PATH`. It checks
API health and the process's actual asset and tool paths, then waits for
controller termination. This reproduces and verifies the launcher fix.

`reports/ssh/report.json` records nine passing installed-node workflow checks
against the same archive and static executable. The fixture transfers the
archive through SSH, activates the real user service, imports client-only OCI
bytes, deploys an application in Firecracker, and exercises exec, logs, binary
copy, forwarding, connection loss, and controller recovery. It also completes
update, pinned rollback, retained stop/start, and removal.

The report confirms owned server cleanup, no retained state root, and no
transport cleanup error. All 98 recorded server and SSH process identities
were checked after the driver exited and had ended. Archive, executable,
driver, and node-probe identities agree with the current retained inputs.

## Reproduce

Use a new report directory for the SSH fixture:

```sh
uv run --no-project scripts/test_install_formats.py \
	--archive .artifacts/native-ready/cell-linux-amd64.tar.gz
nix develop --command uv run --no-project scripts/test_remote_install.py \
	--archive .artifacts/native-ready/cell-linux-amd64.tar.gz \
	--fixture --report-dir .artifacts/native-ready/reports/ssh-new
```

The SSH fixture uses one host kernel. It does not qualify the complete
workflow between two separate machines. Jailed-system work remains deferred.

## Upgrade limitation

The genuine earlier release archive was deleted to save disk space. Full
predecessor-to-current qualification therefore remains open. The refreshed
`test_install.py` uses independent forward upgrades at its six interruption
boundaries, then tests refusal of a legacy downgrade. That complete driver
has not passed against this final archive and a genuine predecessor.
Current format checks do not substitute for that upgrade qualification.
