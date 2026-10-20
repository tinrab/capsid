# Installed-node SSH acceptance

[`scripts/test_remote_install.py`](../scripts/test_remote_install.py) transfers a
native archive over host SSH, installs a temporary diagnostic user service, and
drives the installed node through a private Cell context. The server needs no
checkout or development environment. The driver retains its exact source,
server probe, artifact identities, process identities, and cleanup outcome.

## Current evidence

The current evidence uses a disposable SSH server on one Linux host. The client
runs in a private mount namespace. Its input directory is a private tmpfs, and
`/dev/kvm` is replaced with `/dev/null`. The actual SSH server, systemd user
manager, and KVM node run outside that namespace. The client executable search
path contains only Cell and OpenSSH.

The server publishes on `127.0.0.2`. A client HTTP guard occupies the same port
number on `127.0.0.1` and returns different content. Explicit forwarding binds
another client loopback port. This catches accidental local publication and
forwarding to the wrong target.

This fixture shares the host kernel and machine identity. Its report records
`fixture: true` and `actual_separate_machine: false`. It does not qualify two
physical machines, last-session logout, another client operating system, or
the deferred jailed installation path.

| Artifact           | Identity                                                           |
| ------------------ | ------------------------------------------------------------------ |
| Native archive     | `/var/tmp/cell-node-remote-qualified.tar.gz`                       |
| Archive SHA-256    | `f92f3fdfd26e3e1b73ff1e50ca928bbf98a23b527651bd4df0dc4eff05b7dfaa` |
| Archive size       | 37,487,331 bytes                                                   |
| Static CLI         | `/tmp/cell-remote-installed-qualified-static`                      |
| Static CLI SHA-256 | `57d65b33d7e0e18fc180973406ae0deba419df0ebeed9a16a9d6d52eb6ea0479` |
| Normal CLI         | `/tmp/cell-remote-installed-qualified-normal`                      |
| Normal CLI SHA-256 | `3a5c274c8602405331190cf8215dfc7c1ebb7524f1bd74580264b36e00d7702d` |

`/tmp/cell-remote-installed-qualified/report.json` passed nine checks:

- Server identity, Python, real KVM, and systemd user-manager preflight.
- Client-only files absent on the server and no usable client KVM device.
- Archive byte transfer, verified bootstrap, and native service activation.
- OCI import and declarative deployment from client-only paths.
- Remote exec, logs, and bidirectional binary file copy.
- Explicit forwarding, distinct publication addresses, and three successful
  Ctrl-C shutdown trials.
- Actual client SSH termination, continued server execution, and deployment
  replay preserving the original instance, attempt, and publication.
- Installed controller restart adopting the original VM and publisher.
- Update, pinned rollback, retained stop/start, workload removal, and cleanup.

The report records 89 client SSH processes and 13 server processes. All ended,
and the owned server directory was removed. Server process identities remain
separate from client identities because a different machine has its own PID
namespace. The driver checks server termination through SSH before recording
success. A separate local audit rechecked those identities for this fixture
and retained `/tmp/cell-remote-installed-server-audit.json`.

[`scripts/test_remote_install_guards.py`](../scripts/test_remote_install_guards.py)
passed six additional real-SSH checks in
`/tmp/cell-remote-installed-guards-qualified/report.json`. They cover same-host
production rejection before node mutation, modified-probe rejection, foreign
archive ownership rejection, owned cleanup, offline cleanup retry, and refusal
to infer ownership from an incomplete report. The combined provenance audit
covers 15 checks and 92 ended client process identities:

```sh
uv run --no-project scripts/audit_scaling_reports.py \
	--manifest /tmp/cell-remote-installed-current-manifest.json \
	--output /tmp/cell-remote-installed-current-audit.json
```

The source passed 196 workspace tests, warning-denied Clippy, formatting,
Python lint, and 24 protocol-version checks. Logs are
`/tmp/cell-remote-install-rust-tests.log`,
`/tmp/cell-remote-install-clippy.log`, and
`/tmp/cell-remote-install-normal-build.log`.

## Forwarding interruption fix

Earlier fixture runs timed out waiting for forwarding to exit after SIGINT.
The old select loop recreated and cancelled `tokio::signal::ctrl_c()` while
handling connections. The process could retain Tokio's installed signal
handler without a subscribed interrupt listener between iterations.

Forwarding now creates persistent SIGINT and SIGTERM listeners before printing
its listening address. Each loop iteration receives from those same listeners.
The current installed-node run passed three forwarding interruption trials.
An earlier run of the same static executable also passed all three trials.
No protocol, guest artifact, or storage schema changed.

## Reproduce the fixture

Use the development environment, host Rust, and a freshly built native archive.
Choose fresh report directories:

```sh
uv run --no-project scripts/test_remote_install.py \
	--archive /var/tmp/cell-node-remote-qualified.tar.gz \
	--fixture --report-dir /tmp/cell-installed-fixture-new
uv run --no-project scripts/test_remote_install_guards.py \
	--archive /var/tmp/cell-node-remote-qualified.tar.gz \
	--report-dir /tmp/cell-installed-guards-new
```

Adding `--preflight-only` checks the endpoint without creating node files.
`/tmp/cell-remote-installed-preflight-only/report.json` records a successful
fixture preflight with `node_mutations_started: false`.

## Run against a separate server

The invoking machine currently needs Linux with `/proc`, Cell's native archive,
Python, and OpenSSH. The server needs Linux x86-64, Python 3.11 or newer,
read/write KVM access, a running systemd user manager, and enabled user
lingering. SSH configuration must already provide authentication and trusted
host keys. The driver does not elevate privileges or change login policy.

```sh
uv run --no-project scripts/test_remote_install.py \
	--archive /path/to/cell-node-linux-x86_64.tar.gz \
	--endpoint ssh://owned-server \
	--ssh-config /home/operator/.ssh/cell-acceptance.conf \
	--preflight-only --report-dir /tmp/cell-server-preflight-new
```

Both boot and machine identities must differ from the client. A same-host
endpoint or missing persistent user manager returns exit status 77 before
creating node files. A successful preflight returns zero. Remove
`--preflight-only` and choose another fresh report directory to run acceptance.

The driver creates only a unique private `/var/tmp/cell-ra-*` directory and
temporary `cell-accept-*.service` user unit. It removes its workload, confirms
termination, disables its unit, and removes its directory. It never replaces
the ordinary `cell.service` or an existing installation. A failed run retains
its client configuration and failure report.

To retry a failed run's owned server cleanup:

```sh
uv run --no-project scripts/cleanup_remote_acceptance.py \
	--report /tmp/cell-server-failed/report.json
```

Cleanup validates the retained client and probe hashes and the server's owner
record. Its separate `.cleanup.json` receipt binds to the original report.
Confirmed retries use that receipt without reconnecting. An absent directory
alone does not establish process termination. The original test outcome is
never rewritten by cleanup.
