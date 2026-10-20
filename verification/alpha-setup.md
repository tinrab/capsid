# Alpha setup source checks

The `0.1.0-alpha.3` source candidate passes the development source tier:

```sh
uv run --no-project scripts/dev.py --tier source
```

The [source report](../.artifacts/alpha3-storage-1b1ba0ca/source-report.json),
[source identities](../.artifacts/alpha3-storage-1b1ba0ca/native/source-files.json), and
[complete log](../.artifacts/alpha3-storage-1b1ba0ca/source-final.log) record
459 passing Rust tests, one ignored native VM test, five passing installer
bootstrap tests, and three passing scratch-placement tests. Clippy with warnings
denied, Rust and Python formatting, Python lint, version metadata, documentation
links, and a linked CLI build also pass. Controller format remains 36 and worker
format remains 23.

## Installation and startup

The installer tests copy the two Python files shipped in the archive into a
temporary directory outside the checkout. Help succeeds without the project
Python path or bytecode writes. User-service defaults and custom paths are
checked separately from worker defaults. Diagnostic execution remains explicit.

Rust tests exercise receipt discovery and validation. CLI integration tests run
the actual executable from temporary installed directories. They cover local
socket discovery, invoking-host startup while a remote context is selected,
healthy-service idempotency, explicit service overrides, and missing-installation
instructions.

Startup now checks systemd's `MainPID` against the connected Unix socket's peer
credentials before sending the health request. It validates API version and the
installed execution mode. Tests reject a different process, API version 99, and a
mode mismatch. A FIFO installation receipt is rejected without blocking.

These source tests use a simulated systemctl and HTTP endpoint. Real installation,
startup, applications, and SSH are covered separately by
[native acceptance](alpha-native.md). Parsing the service and job examples in the
source tests establishes input validity, not successful application execution.

## Parallel executable publication

Parallel setup tests exposed `ETXTBSY`: another thread could fork while a fixture
executable was open for writing. That child inherited the descriptor until exec,
even after the writer closed it in the parent. Copying the fixture executable
instead of linking it did not remove that race.

The fixture now serializes executable publication against subprocess creation
through the exec handshake. Running children and test assertions remain
concurrent. The [stress log](../.artifacts/alpha2-native-82c568ae/setup-stress.log)
records 20 normal parallel runs, covering 180 setup cases. The
[pre-fix syscall trace](../.artifacts/alpha2-native-82c568ae/setup-exec-before-fix.trace)
retains the inherited writable descriptor and failing exec sequence.

## Scratch placement

Explicit staging directories now take precedence over `CELL_TEST_SCRATCH_ROOT`.
The new `default_dir` argument lets disposable workspaces retain an environment
override. Existing drivers use that argument for their workspace defaults.

Tests publish a file with a real hard link while the shared workspace setting
points at another filesystem. They also verify workspace defaults and explicit
root selection. The [release build](../.artifacts/alpha3-storage-1b1ba0ca/build/build-steps.json)
uses RAM for compilation and publishes the completed archive on the destination
filesystem. It no longer fails with a cross-filesystem hard-link error.

The ignored native test, independent operator acceptance, and physical-host checks
retain their separate gates. Normal persistent-storage acceptance now passes
against the [alpha.3 archive](alpha-native.md). Earlier
[source evidence](../.artifacts/alpha-setup-source-7vmps3b0/report.json) remains
associated with its original source.
