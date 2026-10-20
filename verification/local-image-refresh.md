# Local-image workflow refresh

Two fresh diagnostic nodes ran the unchanged public image workflow using the
retained [native archive](native-release-refresh.md). Both passed all 19 checks.
The reports are `.artifacts/local-image-ready/trial-1/report.json` and
`trial-2/report.json`. Their common executable SHA-256 is
`3de245c6d93ab602c6f2b73b20f2df1f236836d1c3b5d7d9c27848d9d94d5452`.
The OCI fixture archive SHA-256 is
`036c9aa167bf4673ab3750f3437cbb6e85ef1aa2cfc175c18fdf5c7602592090`.

## Verified behavior

[`test_images.py`](../scripts/test_images.py) exercises archive and layout
imports, equivalent retries, shared conversion across aliases and archive
encodings, default commands, argument and environment overrides, daemon
restart, and retained creation receipts after content loss. It also checks
exec and stop, running and stopped image pins, eviction, reimport, and a real
application run after eviction. Both trials end with empty charged cache
usage and remove their owned node state.

The companion [installed-node SSH workflow](native-release-refresh.md) uses
the same archive and covers logs and binary copy. Together these repository
commands cover the complete local image workflow requested by the checklist.
They do not replace the remaining crash-boundary and concurrency acceptance.

The retained workspace test log,
`.artifacts/native-ready/rust.log`, records the passing
`platform_and_expansion_limits_fail_before_unpacking` test. The OCI validator
accepts Linux `amd64` and rejects an `arm64` fixture before unpacking.
[`images.md`](../docs/images.md#inputs-and-selection) specifies its mapping to the
`x86_64` backend. Local OCI selection occurs inside the disposable builder
before layer application. It does not inspect an opaque archive before
admitting that builder. Registry selection validates before layer download.

## Measurements

Both trials use the same package, guest bundle, fixture, diagnostic execution,
and host. Each starts with empty node state. Host page caches are not cleared.
The table reports elapsed wall time for this small fixture, not general
application performance.

| Operation                           | Trial 1 seconds | Trial 2 seconds |
| ----------------------------------- | --------------: | --------------: |
| Cold archive import                 |           1.453 |           1.344 |
| Cached archive import               |           0.011 |           0.011 |
| First prepared application run      |           0.959 |           0.955 |
| Cached run after controller restart |           1.157 |           0.966 |

Each trial records a 33,554,432-byte application disk, 67,108,864-byte runtime,
45,064,368-byte kernel, and 147,364,016 logical cache bytes before collection.
Independent ext4 conversions have different application disk hashes. Both
reports retain those hashes; the comparison requires identical kernel and
runtime identities and equal application disk sizes.

Applications use 128 MiB memory, 64 MiB private writable disks, and disabled
egress. Host Linux is 6.18.56 on x86-64; the observed guest kernel is 6.1.188.
The package supplies Firecracker and jailer 1.17.0, mke2fs 1.47.4, guest bundle
schema 7, and preparer `cell-builder-0.1.0/umoci-0.6.0/ext4-7`.
The complete preparation limits in [image support](../docs/images.md) remain
separate from these application limits.

`.artifacts/local-image-ready/comparison.json` retains both reports' hashes,
timings, artifact identities, guest inputs, host information, tool output, and
application limits. The directory also retains the exact driver and a small
comparison script. That script needs a `node` directory extracted from
the retained native archive. The duplicate extraction is removed after
verification to save space.

## Reproduce

Build the fixture with `scripts/build_oci_fixture.py` or retain its existing
archive and layout. Extract the native archive into a new directory, then run
this command twice with different report directories:

```sh
nix develop --command uv run --no-project scripts/test_images.py \
	--cell /path/to/extracted-node/bin/cell \
	--assets /path/to/extracted-node/share/cell/guests/builder.json \
	--diagnostic-unjailed --report-dir /path/to/new-trial-report
```

These are functional KVM checks. They do not qualify host containment,
predecessor upgrades, separate-machine operation, every preparation
interruption boundary, or complete phase-two release acceptance.
