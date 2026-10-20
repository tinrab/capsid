# Application readiness verification

The implemented contract is [application readiness](../docs/readiness.md).

## Reproduce

Use host Rust in the locked development environment. Build guest artifacts
sequentially, then build the ordinary CLI:

```sh
nix develop
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
CARGO_INCREMENTAL=0 cargo build -p cell-cli --locked -j 2
uv run --no-project scripts/test_readiness.py \
	--prepared fixtures/hello/prepared.json \
	--assets fixtures/builder/builder.json \
	--diagnostic-unjailed --report-dir /tmp/cell-readiness-NEW
```

The driver accepts `--cell`, `--older`, and `--legacy-prepared`. The latter two
exercise a real previous controller and old guest artifacts, including a
development manifest that falsely advertises the new guest capability. Use a
fresh report directory. The driver copies the executable and records input
hashes before starting its private node.

## Coverage

The driver runs a real HTTP server inside Firecracker with KVM. A guest-side
positive control proves that the application serves data before its health
endpoint exists. Publication must still fail. Creating the health endpoint
opens traffic; removing it reaches the failure threshold and withdraws new
connections while an existing streamed response continues. Restoring the
endpoint reopens traffic in the same VM.

Further checks cover:

- Exec, copy, and logs while unready.
- Health withdrawal and recovery while the controller is dead.
- Retained start with the pinned check and writable disk.
- A regular-file check, marker removal, and rejection of a directory as readiness.
- OCI conversion with the new runtime and TOML timing and threshold settings.
- A slow HTTP endpoint that times out while management and normal serving work.
- A synchronous deployment client that remains pending until readiness succeeds.
- Equivalent reapply, stop during failed checks, and cleanup.
- Rejection of unsupported legacy images before VM allocation.
- Actual capability negotiation against an old guest despite forged metadata.
- Actual controller downgrade refusal and old-daemon preflight before input I/O.

Rust tests exercise threshold hysteresis, saturated counters, invalid paths and
timing, unknown check fields, redirects, malformed and oversized headers, an
absolute deadline under byte trickling, and stale successful observations.
An interrupted-sleep regression proves that checks still respect their minimum
interval. The focused failure before the deadline loop is retained in
`/tmp/cell-readiness-interval-before.log`.

The first CGI recovery test exposed a response-parsing compatibility gap.
`/tmp/cell-readiness-http-debug` contains its daemon logs; the captured response
used LF-only CGI headers. The monitor now uses `httparse` with bounded storage
and field count. Tests cover those responses and valid underscore header names
alongside malformed input.

## Recorded results

The schema-13 delivery passed these real-KVM suites:

| Check                                                                       | Result    | Report                                                    |
| --------------------------------------------------------------------------- | --------- | --------------------------------------------------------- |
| Readiness, `on-failure` independence, CGI recovery, and actual old runtimes | 13 passed | `/tmp/cell-readiness-policy-checked/report.json`          |
| Ordinary TCP publication regression                                         | 14 passed | `/tmp/cell-readiness-publications-regression/report.json` |
| Ordinary declarative service regression                                     | 10 passed | `/tmp/cell-readiness-workloads-regression/report.json`    |

All three reports used ordinary executable
`03c4706798039616bc8abb05670a26cabe62e862da0ea2de6f73f1bab96bbe5b`.
The final readiness driver is
`ce2a78bd62571d4737eebea6ad67caecdc296ce2281b435c183956e26985cf4e`.
The actual previous controller was schema 12, executable
`3c1000e81f624e73a099fc9b86f6223cf45027a16bbc2f304a4856d9276e13e2`.
An earlier complete readiness run is also retained at
`/tmp/cell-readiness-main-checked/report.json`, before enabling `on-failure`
in the web readiness scenario.

The independently rebuilt fixture manifest is
`6cd2329030bc29e1a9c182b7b799e33ec73853a6077cbe5e4f63acb2d21c114a`
at `/var/tmp/cell-readiness-checked-guests/fixture/prepared.json`.
The builder manifest is
`c13abaf0ec7c212b8cc44fc750a1c063751e78581496a6dc9e3612694367a3e6`
at `/var/tmp/cell-readiness-checked-guests/builder/builder.json`.
Both declare readiness capability 1. The builder bundle is schema 7; guest
protocol and prepared metadata remain version 2. The worker journal remains 8.

Workspace tests passed 139 cases in `/tmp/cell-readiness-rust-final.log`.
Clippy passed with warnings denied in `/tmp/cell-readiness-clippy-final.log`.
Rust formatting, Python lint, Python compilation, and all 16 generated protocol
checks passed. `/tmp/cell-readiness-verification-audit.json` verifies the three
reports, current executable and driver hashes, and actual process identities.
All recorded processes were dead and no owned test runtime remained.

## Evidence limits

These are real-KVM diagnostic checks. They do not qualify jailed containment,
physical host reboot, liveness-driven restart, updates, or rollback. Readiness
gates new connections; it does not revoke established streams. The HTTP check
uses IPv4 loopback with no redirect following, TLS, or external command execution.
