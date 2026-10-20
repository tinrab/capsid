# Phase-two implementation evidence

[Endurance verification](endurance.md) now passes the 1,000-cycle release gate
on the indexed native package. The independent audit checks 64 resource
samples and all 3,006 ended process identities. The current package also passes
234 Rust tests, 17 native recovery/inventory checks, and 13 installer format
checks. [Recovery-inventory verification](recovery-inventory.md) records its
identity and the retention lookup correction. These later results retain their
own execution scope; earlier increments below keep their original artifacts.

[The platform and phase review](platform-selection.md) closes the image
preparation checklist. The current build passes 225 Rust tests and Clippy,
nine input checks with a nested-index control, and 17 public registry checks.
The refreshed native archive passes 13 installer format checks and all six
forward-upgrade interruption points using a retained genuine predecessor.
The separate-machine and additional-client-platform deployment checks remain
open in `todo.md`. The sections below retain each increment's own executable
identities and verification scope.

[Preparation interruption verification](preparation-recovery.md) closes the
transfer, unpacking, publication, cleanup, and worker-boundary recovery items.
Its 74-check audit includes 40 fresh checks and 34 retained checks for the
exact executable, with all 156 recorded process identities ended. Terminal
outcomes stay stable on same-ID replay; fresh requests recover known failures.
The unavailable legacy-controller check remains explicitly unverified.

[Converted-image lifecycle verification](converted-lifecycle.md) reruns the
original guest, CLI, and worker fault suites against checksum-identical
artifacts from a real OCI conversion. All 40 checks pass, including ten
repeated lifecycle cycles. The audit confirms all 85 recorded process
identities had ended. The complete preparation interruption gates remain open.

[Preparation resource verification](preparation-resource-refresh.md) closes
the combined resource-limits checklist item. Its 70-check audit includes both
actual 300-second deadlines, malformed inputs, shared admission, and retained
concurrency evidence for the exact executable. Every one of its 259 recorded
process identities had ended. The broader interruption and phase-release
gates remain open.

[Concurrent-image verification](image-concurrency-refresh.md) records 64
current checks across acquisition, builder concurrency, preparation recovery,
and cache collection. It closes the concurrent-image ownership checklist item;
the complete preparation interruption and phase-release gates remain open.

[Current local-image measurements](local-image-refresh.md) record two fresh
19-check public import and cache-reuse runs against the retained native
archive. They include cold and cached timings, artifact sizes, cache usage,
guest identities, and actual tool versions. Historical `/tmp` reports below
were deleted to reclaim disk space; the new reports live in `.artifacts`.

[Host formatter verification](builder-formatter.md) records the new process
receipt and 60-second formatter deadline. The final normal and fault builds
pass eight formatter checks, 29 input-failure cases, eight concurrency checks,
and six checks of the unchanged 180-second VMM deadline. All 208 workspace
tests pass. Resource admission and full-pipeline timing still require the
remaining checklist audit; this does not close the whole resource-bound task.

[Metadata policy verification](metadata-policy.md) records explicit rejection of
unsupported filesystem features in recipe `ext4-7`. The current build passes
25 policy checks, 14 preservation checks, and 19 pinned-image compatibility
checks. The policy and preservation reports have a combined audit of 58 ended
process identities. All 207 workspace tests, 117 parser tests, and three guest
reproducibility checks pass. This closes the filesystem metadata task within
the documented profile. Resource limits, interruption coverage, and phase-wide
closeout remain open.

[Filesystem metadata verification](filesystem-metadata.md) records the
nanosecond timestamp and OverlayFS hard-link corrections in recipe `ext4-6`.
The final build passes 14 metadata checks, 13 image diagnostic regressions,
nine stopped-copy regressions, 12 retained-start regressions, and three guest
reproducibility checks. The
metadata and diagnostics reports have a combined audit of 28 ended process
identities. That earlier recipe left unsupported metadata rejection open; the
profile above closes it.

[Image diagnostic acceptance](image-diagnostics.md) records typed source,
acquisition, compatibility, conversion, resource, and timeout errors separately
from application launch and exit. Its current builds passed 31 acceptance
checks and 200 workspace tests, including legacy records and guests. The
recorded artifact hashes and scoped cleanup evidence remain with those results.

[Image inspection acceptance](image-inspection.md) records source and platform
metadata, referenced cache usage, and preparation-ID history after eviction.
The normal and fault builds passed 25 checks with 24 recorded process
identities, all ended. Each report retains its exact executable and driver
identities; these results do not replace earlier artifacts below.

The [builder concurrency acceptance](builder-concurrency.md) records the
current configurable builder limit, independent image progress, shared
materialization, and adoption when the limit decreases on restart. Its recorded
build passed eight concurrency checks, 18 image interruption checks, and five
cache-quota regression checks. Earlier results below retain their original
artifact identities and test scope.

## Current state

The conversion core runs in a disposable Firecracker VM. It consumes a local OCI layout archive and produces a read-only ext4 application disk. Fresh application VMs can execute that disk through the existing lifecycle implementation.

The public image API, persistent catalog, and positional `cell run NAME` path run imported OCI content without a caller-supplied prepared manifest. Local layout directories and archives are supported. Launches honor image user, groups, working directory, environment, and stop signal. Canonical conversions are shared across archive encodings. Public-registry acquisition, automatic cold runs, cache quotas, and pruning are implemented. The [local image contract](../docs/images.md) describes current behavior; the historical sections below record the versions used at each development step.

Trusted fixture and builder bundles now reproduce byte for byte across independent builds. A separate fresh-source, fresh-Cargo, empty-node-state workflow builds the CLI and guest bundle, runs the pinned existing Python image through normal acquisition, and verifies HTTP, exec, copy, PTY, stop/start, controller recovery, named-volume data, declarative deployment, and cleanup. See [reproduction and clean-setup evidence](reproducible-guests.md) for inputs, commands, hashes, and repeated warm timings. This closes the reproducible-builder and clean-environment tasks, while the remaining image-metadata, interruption, and phase-wide audit tasks stay open in [todo.md](../todo.md).

Local networking, interactive sessions, copy, retained-instance start, named volumes, and automatic removal have their own acceptance records. The first declarative service delivery and its regressions are recorded in [workload verification](workloads.md). None of these diagnostic results qualify jailed host containment.

Ordinary instances and declared services now also share explicit automatic
restart policy. See [restart verification](restart.md) for backoff, manual
suppression, capacity admission, disk fencing, and uncertainty handling.
Their execution histories also have [bounded retention](retention.md), including
collection recovery and admission on a constrained metadata filesystem.
HTTP and regular-file checks now provide [application readiness](readiness.md),
with publication gating, controller-outage recovery, and actual old-runtime
capability checks.

## Input and tooling contract

Inputs are OCI layout directories and uncompressed tar archives of those layouts. The client packages directories through anchored directory descriptors, rejects symlinks, and sends opaque content. The outer archive permits `oci-layout`, `index.json`, and regular SHA-256 blob files. Transport links, special files, escaping paths, duplicate files, and Docker-save archives are rejected. Layer filesystems are unpacked by `umoci` inside the builder VM.

`cell-image` uses `oci-spec` 0.10.0 for OCI schemas. It selects Linux `amd64`, supports nested image indexes with bounded depth and descriptor count, and rejects ambiguous image selection. Its validator checks compressed descriptor sizes and digests, uncompressed layer DiffIDs, layer count, archive entry count, and expanded bytes. Tar and gzip layers are supported. Other compression formats are rejected explicitly. Full Docker schema-2 conversion has not been qualified.

The initial limits are 512 MiB of source content, 1 GiB of uncompressed layer data, 100,000 entries, 128 layers, and 1 MiB per JSON metadata document. Image process metadata is limited to 32 KiB. The direct conversion acceptance VM uses one vCPU, 256 MiB RAM, a 128 MiB work disk, a 64 MiB output allocation, a 60-second deadline, and at most 4 MiB of captured serial output.

The daemon admits one builder at a time with a 384 MiB memory reservation alongside application reservations. Its builder uses 256 MiB guest RAM, a 512 MiB work disk, a 512 MiB output allocation, a 180-second VMM deadline, and a 64 KiB retained serial log. Filesystem size is estimated from the unpacked tree. After confirmed VMM shutdown, the host validates the returned size and trims unused output before hashing and publication. The small fixture produces a 32 MiB disk.

The builder uses static `umoci` 0.6.0 and static e2fsprogs 1.47.4 from the locked flake. The builder executable uses the host Rust toolchain's musl target. Kernel and BusyBox retain the existing flake pins. `scripts/build_builder.py` builds the trusted guest without converting an application image. Build fingerprints include binaries, init scripts, the image recipe, and image helper code.

The converter preserves entrypoint, command, environment, working directory, user, and stop-signal metadata. Guest protocol version 2 carries process settings through the same launch path for named images and development prepared manifests. The agent resolves accounts inside the application filesystem and retains the resolved identity for inherited exec commands.

## Reproduce the conversion test

Run inside the development environment:

```sh
nix develop
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
uv run --no-project scripts/build_fixture.py
cargo build -p cell-cli --locked
uv run --no-project scripts/test_builder.py --diagnostic-unjailed --report-dir /tmp/cell-builder-evidence
```

Use a fresh report directory. The test requires explicit diagnostic mode and does not silently select it. It boots the builder with no network device, then boots fresh application VMs. The host creates an input filesystem containing one opaque archive file. It never mounts or extracts the resulting application filesystem.

The builder verifies source content before applying layers, formats its assigned output block device, synchronizes output, unmounts its work and input filesystems, and shuts down. The driver requires an attempt-matched result and a committed marker, rejects kernel panics, and waits for actual VMM termination before hashing or using the application disk.

The generated OCI fixture has two gzip layers. It includes deletion markers, an opaque directory, symbolic and hard links, and a file owned by UID 1001 and GID 1002. The test verifies those properties through commands inside the converted application VM. Two instances share the same prepared application disk but have independent writable overlays.

## Initial verified result, October 18, 2026

`/tmp/cell-builder-acceptance-3/report.json` records `diagnostic_pass` on Linux x86-64 kernel `6.18.56`, using Firecracker 1.17.0 and guest kernel 6.1.188. The builder completed conversion and shutdown in approximately 0.81 seconds for this small fixture. This is a single development measurement, not a general image-preparation benchmark.

- OCI manifest: `sha256:f296a8ed9f4d54084f9d2fb70062f2142bd84d979f9f57d23a8d090374bc4b25`.
- OCI archive SHA-256: `036c9aa167bf4673ab3750f3437cbb6e85ef1aa2cfc175c18fdf5c7602592090`.
- Builder disk SHA-256: `32b73be4af57e797375f0ac02d9ef44a532147541555b39404432d0d76b90243`.
- Converted application disk SHA-256: `3ba377367fd791a3e9b18beee0766cfc0a2a5c0f726a420f857fef1f899bdf51`.

The run passed twelve checks covering guest-side unpacking, confirmed builder termination, immutable builder runtime, actual application output and exit, whiteouts, opaque directories, symbolic links, hard links, ownership and modes, independent instance writes, immutable prepared application data, and cleanup.

A subsequent run, `/tmp/cell-builder-acceptance-4/report.json`, passed thirteen checks, including a second builder VM given a corrupted compressed layer. That guest reported the descriptor digest mismatch, emitted no successful conversion result or commit marker, and shut down. No prepared image was published from the failed conversion. The successful output disk in that run had SHA-256 `ac10f68531bd22907d29ee1022a418abffaa19475b44b45e682f83253f581cd9`. Disk bytes can differ between rebuilds because ext4 creation assigns fresh filesystem metadata. Conversion identity and output content identity therefore remain separate concepts.

All 24 workspace Rust tests passed. The four new OCI tests use real content-addressed layouts and reject modified content, incorrect DiffIDs, unsupported platforms, expansion beyond configured limits, and transport links escaping their owned layout. Workspace Clippy with all features and warnings denied passed. Python syntax checks and Nix formatting passed.

These are functional diagnostic results. Jailer containment is outside this development phase and is not claimed by this evidence.

## Public CLI, compact disks, and recovery, October 18, 2026

`/tmp/cell-builder-compact-1/report.json` passed all thirteen conversion checks, including filesystem semantics, separate writable instances, and corrupt-layer rejection. Its output is 33,554,432 bytes. Builder conversion and shutdown took approximately 0.82 seconds for this fixture. Output SHA-256 was `60b38382a5a1d6142fc3101c54666ecaa91b551f65576dd69535e851b3899a7d`. This measurement excludes daemon upload, host hashing, and application startup.

`/tmp/cell-image-responsive-1/report.json` passed nine public CLI checks. It imported the archive without a prepared manifest, reused a request ID and conversion across aliases, ran default and overridden commands, merged environment overrides, retained the catalog across daemon restart, and cleaned owned resources while preserving the cache.

`/tmp/cell-image-layout-1/report.json` passed eleven public CLI checks after adding directory input. Both the OCI layout directory and its archive resolved to the same OCI manifest. Reimporting the unchanged directory reused its preparation operation. The directory transport test also rejects symlinks and enforces the encoded byte budget.

Application artifact hashing and private filesystem creation now run in the independent supervisor. The controller validates bounded manifest metadata and persists launch intent. Before creating a VMM, the supervisor verifies full artifact hashes and checks stop intent again. A failed hash becomes a preparation failure without an application launch.

`/tmp/cell-image-fault-2/report.json` passed eleven checkpoint-based checks using real KVM. It verified a discarded import response, shared preparation across concurrent aliases, daemon restarts before conversion and before publication, compact output, stop before application launch, corruption rejection before VMM creation, interrupted publication, and explicit retry with a fresh attempt. The test verifies process identities and termination before resource removal.

Selected command latencies from that run:

| Operation while preparation was paused                  | Seconds |
| ------------------------------------------------------- | ------- |
| `ps` during conversion                                  | 0.0038  |
| inspect a running instance during conversion            | 0.0032  |
| read application logs during conversion                 | 0.0228  |
| stop a running instance during conversion               | 0.2098  |
| persist creation before disk preparation                | 0.0018  |
| `ps` during application disk preparation                | 0.0051  |
| inspect during application disk preparation             | 0.0048  |
| persist stop intent during application disk preparation | 0.0019  |

These are single development measurements with deterministic checkpoints, not load-test results or preparation-throughput benchmarks. Checkpoints exist only in the `fault-injection` build.

`/tmp/cell-lifecycle-responsive-1/report.json` passed the existing lifecycle fault suite after moving disk preparation. It covered worker crashes, cleanup recovery, forced termination of an unresponsive guest, bounded logs and disks, and two repeated lifecycle cycles.

Reproduce the recovery suite after building the fixture and guest bundle:

```sh
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_image_faults.py --diagnostic-unjailed --report-dir /tmp/cell-image-fault-evidence
```

Rust workspace tests now include output-size overflow checks and deterministic, bounded directory packaging with source-link rejection. Interrupted transfer, live VMM orphan recovery, every publication boundary, and prune races remain unqualified. The active checklist retains those tasks.

## Complete local workflow timing sample

`/tmp/cell-image-layout-timings-1/report.json` passed all eleven public workflow checks with the final development executable. It records these wall-clock timings:

| Command                                                  | Seconds |
| -------------------------------------------------------- | ------- |
| First archive import, including transfer and preparation | 11.429  |
| Import the cached archive under another name             | 0.038   |
| First run from the prepared image                        | 3.205   |
| Run the cached image after daemon restart                | 3.107   |

The prepared application disk is 32 MiB, the application runtime is 64 MiB, and the kernel is 45,064,368 bytes. In that run, the content store held 180,918,448 logical bytes after importing the archive and directory forms. This included two separately converted output disks before canonical manifest-based deduplication was implemented. The report records all three prepared artifact digests and executable SHA-256 `87a935fc710fbf1ea1b005a817cc691a979e27c79f8ce85ee3d5d86acf854de0`.

This is one run of the unoptimized Rust development build on the same Linux `6.18.56` host, using Firecracker 1.17.0 and the pinned Linux 6.1.188 guest. It is not a release-build benchmark. Run latency includes full artifact verification in the application supervisor, private-disk creation, VM boot, application output, and exit observation.

The all-features workspace test run passed 28 tests, and a subsequent focused OCI run passed six tests after adding explicit Docker-save rejection coverage. There are now 29 Rust tests in the workspace. Workspace Clippy with warnings denied, Rust formatting, Python syntax checks, and whitespace checks passed.

## Image process settings and guest protocol version 2

`/tmp/cell-process-settings-3/report.json` passed seventeen checks through the public CLI and real Firecracker VMs. The executable SHA-256 was `1832cbb69da525395bcd5389080f2f889d65385259c7556e1e9ceecd44df9432`.

The suite demonstrated:

- Numeric UID/GID execution without account files, a non-root working directory, and successful application writes.
- Named users, an absolute passwd symlink resolved inside the application, primary groups, and supplementary groups.
- Exec inheritance of resolved credentials, environment, and working directory, including after account-file changes and daemon restart.
- Explicit exec overrides, suppression of supplementary groups with an explicit group, and request deduplication that includes overrides.
- Environment defaults, empty values, duplicate keys, CLI precedence, and exclusion of host environment.
- Preserved image-owned `/ready` data with no implicit readiness claim.
- Image `SIGUSR1` delivery to a non-root application, which exited with the expected code 23. Stop and observation took approximately 0.224 seconds in this run.
- Forced termination when an application ignored an overridden `USR2` stop signal.
- Distinct launch failures for unknown users, unknown groups, missing directories, denied directory access, and missing executables.
- Cleared entrypoint behavior and rejection of a missing executable before instance creation.
- A static Rust application whose image has no shell or Cell management files.
- Rejection of invalid settings before creation and incompatible guest protocol metadata before boot.
- Removal of instance-owned resources.

Fixture archive identities:

| Fixture                             | SHA-256                                                            |
| ----------------------------------- | ------------------------------------------------------------------ |
| Named user and supplementary groups | `9e7733f5a01a1622a8e66587f01a3109c9eff8f4f0d7d39273fbc4fbccdaaad1` |
| Numeric non-root user               | `3f7a0ae642c8281e40c07d6c28ab67a02a3054f9f0795937ae16b63a10286cdd` |
| Static application without a shell  | `1e2886eb098c9792d04a33e04db4c45c090983e9b5757c4bee2d3697835ece9b` |

The builder now uses `umoci raw unpack` to materialize only the filesystem. Normal `umoci unpack` also generates a runtime bundle and resolves the image user during conversion. That failed on an absolute image passwd symlink, although Cell's agent can resolve it correctly. Runtime user resolution now belongs exclusively to the application guest. The preparer reports `cell-builder-0.1.0/umoci-0.6.0/ext4-3`.

`/tmp/cell-builder-raw-protocol2-1/report.json` passed all thirteen conversion and filesystem checks after this change. `/tmp/cell-guest-protocol2-1/report.json` passed the direct agent protocol suite. `/tmp/cell-image-protocol2-1/report.json` passed eleven public import and run checks, and `/tmp/cell-image-fault-protocol2-1/report.json` passed eleven preparation recovery checks.

`/tmp/cell-lifecycle-protocol2-1/report.json` passed the lifecycle fault suite with two repeated cycles. It exercised worker crashes, cleanup recovery, an unresponsive guest requiring forced VMM termination, bounded disk usage, and bounded log retention with the version-2 agent.

Reproduce the process-settings suite in `nix develop`:

```sh
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/build_oci_fixture.py --mode identity --output fixtures/oci/identity
uv run --no-project scripts/build_oci_fixture.py --mode nonroot --output fixtures/oci/nonroot
uv run --no-project scripts/build_oci_fixture.py --mode shellless --output fixtures/oci/shellless
cargo build -p cell-cli --locked
uv run --no-project scripts/test_process_settings.py --diagnostic-unjailed --report-dir /tmp/cell-process-evidence
```

Prepared manifests, trusted guest bundles, and the guest protocol are version 2. Python builders and protocol drivers derive the wire version from the Rust protocol constant. Version-1 artifacts require rebuilding and reimporting. Existing cache names are not silently replaced.

At this stage, all 33 workspace Rust tests passed with all features. Workspace Clippy with warnings denied, Rust formatting, Python syntax checks, and whitespace checks passed. Broader glibc compatibility, realtime stop signals, registry acquisition, quotas, and pruning remain unfinished.

## Canonical conversion identity and recovery

`/tmp/cell-canonical-images-2/report.json` passed thirteen public workflow checks. Different archive byte streams for the same OCI manifest produced separate validation operations with one conversion key and one prepared image ID. The reused builder emitted a `reused` result without the materialization marker. Reimporting identical transport bytes reused its original operation.

The verified manifest was `sha256:f296a8ed9f4d54084f9d2fb70062f2142bd84d979f9f57d23a8d090374bc4b25`. Its conversion key in this bundle was `sha256:9851ccfab4f9c0f9e30f308961c87fc78b37738ede7f7177d4d7484097a7d8ae`. The key includes trusted kernel, runtime, and builder identities, platform, protocol versions, prepared metadata schema, preparer version, block size, and output-size limits. The preparer is `cell-builder-0.1.0/umoci-0.6.0/ext4-4`.

The input archive and layer identities are validated inside the builder before its control handshake. The host persists the resolved manifest and conversion key before sending a materialization decision. A filesystem lock serializes owners of that conversion and remains held through final operation publication. Cached prepared metadata must match its content ID, and all referenced artifacts are hashed before reuse. Output hashes remain separate from the canonical conversion key.

The cache held 147,364,016 logical bytes for the same archive-and-directory workflow, a reduction of exactly one 32 MiB application disk from the earlier sample. The final executable SHA-256 was `e86ef7525411fdd99df8a6a98509b07994fedd6574e2faa25c307961d2728691`.

| Operation in the final development run              | Seconds |
| --------------------------------------------------- | ------- |
| First archive import, including preparation         | 11.160  |
| Reimport identical archive bytes under another name | 0.036   |
| First prepared application run                      | 2.991   |
| Prepared application run after daemon restart       | 3.001   |

These are single unoptimized development-build measurements. The identical-archive reimport uses an existing operation. A different encoding still requires a validation VM before canonical filesystem reuse, and that import duration was not measured separately.

The public suite also temporarily made a removed instance's prepared metadata unavailable. Retrying its creation through the API returned its original instance and operation IDs with the removed tombstone. A new creation failed without allocating another instance. The API now resolves durable creation requests before checking artifact availability. CLI request resolution across mutable aliases was still pending in this run.

`/tmp/cell-canonical-faults-1/report.json` passed fourteen recovery checks. The added cases verified:

- A resolved digest and conversion key persisted before materialization and survived daemon restart with the same live builder.
- A source with corrupt layer bytes failed validation even when its manifest already had a cached conversion.
- A canonical result survived owner loss after cache commit but before operation publication. The original operation stayed failed, and an explicit new request reused the committed result.

`/tmp/cell-builder-handshake-1/report.json` passed all thirteen direct conversion and filesystem checks with the builder control protocol. `/tmp/cell-canonical-process-settings-1/report.json` passed all seventeen process-settings checks through the new preparation path.

Trusted guest bundles now use schema 3 and declare builder protocol version 2. Application protocol and prepared-image metadata remain version 2. Rebuild old builder bundles with `scripts/build_builder.py`. Older catalog entries retain their original identities and can lack a canonical-resolution record.

All 37 workspace Rust tests passed with all features. Tests cover exclusive conversion ownership, recipe identities, cached metadata content IDs, and creation retries without artifacts. Workspace Clippy with warnings denied, Rust formatting, Python syntax checks, and whitespace checks passed.

At the end of the canonical-conversion step, quotas and pruning were still absent. The following cache work adds them. Registry acquisition and CLI retry resolution were later steps at this point.

## Cache quotas, pruning, and reference recovery

The final normal executable SHA-256 was `a5dc5c63da286d8660b2b86a8476e33f47f0e6561dd8f5fd964dd28f669eafdb`. The checkpoint-enabled executable was `8e40ceb90268c46fea72b3169665b7e57e51ee6984041b5c7d71a685757fd308`.

| Report directory under `/tmp` | Checks | Result                                                  |
| ----------------------------- | ------ | ------------------------------------------------------- |
| `cell-cache-prune-3`          | 12     | Pass, actual Unix API without VMs                       |
| `cell-cache-prune-faults-3`   | 6      | Pass, actual daemon crashes without VMs                 |
| `cell-cache-builder-quota-2`  | 5      | Diagnostic pass, real builder and application VMs       |
| `cell-prune-images-2`         | 19     | Diagnostic pass, public import and application workflow |
| `cell-prune-image-faults-4`   | 18     | Diagnostic pass, preparation recovery and pruning races |

The cache suite rejected an upload before accepting its body when the declared bytes exceeded quota. A second active upload reserved capacity, prevented overcommit, and released its reservation on disconnect. Duplicate publication retained the existing inode and charged bytes. The configured limit survived daemon loss, and the dead upload owner no longer reserved bytes after restart. Pruning preserved an active upload's private staging and a completed transfer's pins. Repeating a completed prune request did not start another sweep, and changing its policy failed.

The cache fault suite paused collection after the durable deletion plan and catalog transition. Health, instance listing, and operation inspection completed in about 0.0074 seconds in this run. Concurrent creation returned HTTP 503 without allocating an instance. Killing the daemon then restarting it resumed the plan. A second case killed it after all unlinks but before result publication. Recovery preserved the original operation's removal counts and retained content published after that deletion.

The builder quota suite used a 128 MiB limit. The builder committed its output and exited, but host publication failed before any prepared image or canonical conversion record appeared. Cache usage was 819,200 charged bytes for the retained source archive, with no remaining reservation or builder resources. Raising the persisted limit to 256 MiB kept the original failed request unchanged. A new request imported and ran the application. Its charged usage was 146,554,880 bytes across five file objects, with no remaining reservation. Explicit pruning returned cache data usage to zero.

The public workflow demonstrated normal collection retaining named images, `--all` protecting a running application and noninteractive exec, and continued protection after stop. Removing the instance then allowed eviction of its unused prepared image, aliases, and artifacts. Historical preparation stayed `ready` with availability `evicted`. Retrying that import reported eviction without creating another job. A new request prepared the image again and a real application VM printed `works`.

Preparation fault tests additionally demonstrated:

- A queued or paused preparation retained its source after its transfer receipt was explicitly released.
- A durable builder-ready snapshot protected output before catalog observation, with the publication lease consumed and the conversion lock released.
- A cache hit completed after pruning captured its controller roots. The test paused the pruning worker before conversion-lock collection, let the builder publish Ready and release its lock, then resumed collection. Refreshing snapshots after the lock scan preserved the prepared image.
- A canonical result and its source survived collection while its preparation owner still held the writer lease and conversion lock, before operation publication.

The recovery test now waits for the controller to observe a surviving builder's resolution after daemon restart. Socket health can become available before the next reconciliation tick. This avoids treating one stale observation as a recovery failure.

Reproduce in `nix develop`, with the existing builder bundle and OCI fixtures:

```sh
cargo build -p cell-cli --locked
uv run --no-project scripts/test_cache.py --report-dir /tmp/cell-cache-evidence
uv run --no-project scripts/test_cache_image_limits.py --diagnostic-unjailed --report-dir /tmp/cell-cache-image-evidence
uv run --no-project scripts/test_images.py --diagnostic-unjailed --report-dir /tmp/cell-images-evidence
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_cache_faults.py --report-dir /tmp/cell-cache-fault-evidence
uv run --no-project scripts/test_image_faults.py --diagnostic-unjailed --report-dir /tmp/cell-image-fault-evidence
```

All 42 workspace Rust tests passed with all features. The log is `/tmp/cell-cache-workspace-tests.log`. Unit checks cover hard-link accounting, reservation limits, expired receipts, dead owners, live builder ownership, stopped-instance and orphan-supervisor references, conversion locks, historical eviction records, and partial deletion recovery. Workspace Clippy with warnings denied, Rust formatting, Python syntax checks, and whitespace checks passed.

The [cache contract](../docs/images.md#cache-limits-and-collection) documents quota scope, limits, transfer receipts, collection policy, and upgrade constraints. These results establish functional diagnostic behavior. They do not qualify jailed containment. At the end of this cache step, registry acquisition, CLI creation retries across mutable aliases, networking, and the broader local-release compatibility matrix remained unfinished.

## Named creation requests and pinned resolution

Named CLI runs now submit their original launch input to `POST /v1/runs`. The controller compares that input before consulting the catalog. For a new request, it resolves the image, validates the result, and commits the original input, OCI manifest digest, prepared image ID, and resolved settings in one SQLite transaction. The existing resolved API continues through the same creation transaction and lifecycle.

`/tmp/cell-run-retries-4/report.json` passed eighteen checks through the real CLI, builder, and Firecracker application VMs. Its normal executable SHA-256 was `c9dad0798e14eb00a884f38c69739ecb17cddb4fa970cb4735abebbb27ca51c7`.

The suite demonstrated:

- A schema-1 controller tombstone upgraded to schema 2 and retained its resolved creation identities. A named retry could not invent its missing original source.
- Matching CLI retries retained the original instance, VM attempt, creation operation, and application output after daemon loss.
- Changed source names, instance names, command, entrypoint, environment, user, directory, stop signal, and resource limits failed with HTTP 409 before new name resolution. Resolved and named inputs could not share a request ID.
- Attached and detached observation reused the same launch input. Concurrent CLI retries without explicit instance names shared one generated name and VM attempt.
- Discarding a creation response after persistence did not create another attempt when the CLI retried.
- Failed launch input and its original failed operation survived instance removal and cache eviction.
- After instance removal, pruning removed the original image name and artifacts. Detached retries still returned the original identities. Attached retries reported unavailable output without relaunching.
- Reimporting a different image under the original name did not alter the old request. A new request selected the replacement image and ran with UID 1001, GID 1002, and working directory `/workspace`.
- Reusing the original instance name did not redirect retries to its new owner. The old UUID still addressed its removed tombstone.

The original OCI manifest was `sha256:f296a8ed9f4d54084f9d2fb70062f2142bd84d979f9f57d23a8d090374bc4b25`. The replacement was `sha256:bb5fb90bcd39aff8e0836961a84bd2a207715f138ddd6052eafa42731cb5841c`. Both selections remain in their respective instance records after removal.

The schema guard was also tested against an actual earlier executable. `/tmp/cell-controller-version-guard-1/report.json` records the same current executable and older SHA-256 `bd215fe497c56cb9bf16075b64d30dc8121c34ffd62bd5641598e83129118766`. The older daemon exited with `unsupported database schema 2` before binding the API socket. The current daemon reopened that state successfully afterward. This test used an empty controller state and started no VMs.

Additional regression reports:

| Report directory under `/tmp`   | Checks | Result                                                                 |
| ------------------------------- | ------ | ---------------------------------------------------------------------- |
| `cell-named-run-process-1`      | 17     | Diagnostic pass, process defaults and overrides resolved in the daemon |
| `cell-named-run-images-1`       | 19     | Diagnostic pass, public import, run, cache, and pruning workflow       |
| `cell-named-run-cache-faults-1` | 7      | Pass, collection recovery and concurrent named creation                |

The first two reports used normal executable `bd215fe497c56cb9bf16075b64d30dc8121c34ffd62bd5641598e83129118766`, before the controller schema bump and final removed-retry diagnostic. The cache fault report used checkpoint-enabled executable `0589a2b0ada3f3dc8cb2e2febfbb47cd33d96f6fd10ac4118980dd59a975f2eb`. It additionally verified that a new named creation returns HTTP 503 without allocating an instance while collection owns cache accounting.

All 44 workspace Rust tests passed with all features. The log is `/tmp/cell-named-run-rust-tests-3.log`. Store checks cover concurrent creators with different candidate resolutions, transactional retry, removal and reopen, legacy records, and schema rejection. The API check replays a named request while its alias and prepared image are absent and the cache lock is held. Workspace Clippy with warnings denied, Rust formatting, Python syntax checks, and whitespace checks passed.

Reproduce the CLI checks in `nix develop` with the builder bundle and `hello` fixture already built:

```sh
cargo build -p cell-cli --locked
uv run --no-project scripts/build_oci_fixture.py --mode nonroot --output fixtures/oci/nonroot
uv run --no-project scripts/test_run_retries.py --diagnostic-unjailed --report-dir /tmp/cell-run-retry-evidence
```

The [creation contract](../docs/images.md#creation-retries) documents request comparison, inspection fields, removal behavior, and schema compatibility. Registry resolution and automatic acquisition remain unfinished.

## Anonymous registry acquisition and explicit pull commands

This step adds `cell pull IMAGE`, node-owned acquisition jobs, verified source blobs in the CAS, and cached registry references accepted by `cell run`. Automatic acquisition during a cold `run` remains unfinished. The [registry contract](../docs/registry.md) documents name normalization, supported formats, transport policy, deadlines, quotas, and retry behavior.

The daemon persists a pull request before network access and commits a verified plan before layer transfer. Plans retain the original root and selected Linux amd64 manifest digests. Restart resumes digest-addressed downloads instead of resolving a moving tag again. Pending selections and handoffs remain cache roots after the acquisition process dies. Two background acquisitions can run while the existing builder admission admits one conversion.

The acquisition adapter uses Reqwest 0.13.5 with rustls, oci-spec 0.10.0, and http-auth 0.1.10. It imposes streamed bounds before buffering whole metadata or token responses. Umoci 0.6.0 still applies layers inside the builder. Application and builder guests receive no registry credentials or network device.

An actual Docker schema-2 conversion initially failed because umoci requires an OCI manifest descriptor. The builder now verifies original content and DiffIDs, then adapts media-type labels in a private manifest for unpacking. It retains original source bytes and manifest identity. This changes the recipe to `cell-builder-0.1.0/umoci-0.6.0/ext4-5`. Trusted bundle schema 4 declares that recipe. The application protocol, prepared metadata, and builder control protocol remain version 2.

The current bundle contains these artifacts:

| Artifact             | SHA-256                                                            |       Bytes |
| -------------------- | ------------------------------------------------------------------ | ----------: |
| Linux 6.1.188 kernel | `c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92` |  45,064,368 |
| Builder runtime      | `a4ca28ddcc41d80b28b92c5727809675bd326d1da1bc8bedc1bf944b4693eff1` | 100,663,296 |
| Application runtime  | `139b2ba39fa1ff331dc03eea44d1bd8ef4a6ac6a6409d1cd3c65d2d9a430ea6b` |  67,108,864 |

The deterministic OCI fixture has root index `sha256:28c9dfc005740d8e2d88333c05c4d985400cdb2346eec8d2971eb3d02fbe2adb`, selecting manifest `sha256:f296a8ed9f4d54084f9d2fb70062f2142bd84d979f9f57d23a8d090374bc4b25`. Its Docker schema-2 wrapper has manifest `sha256:e8afabe15b8afecfb2a02fae805fbcb49f003794c4ceac88cfb8250b76a72405`. Both retain the original selected manifest in the preparation and application instance.

Recorded reports from this step:

| Report directory                 | Result          |                              Checks |
| -------------------------------- | --------------- | ----------------------------------: |
| `/tmp/cell-registry-reader-3`    | pass            |                                  21 |
| `/tmp/cell-registry-images-2`    | diagnostic_pass | 5 for OCI and 5 for Docker schema 2 |
| `/tmp/cell-registry-builder-1`   | diagnostic_pass |                                  13 |
| `/tmp/cell-pulls-5`              | diagnostic_pass |                                  11 |
| `/tmp/cell-pulls-faults-4`       | diagnostic_pass |                                  17 |
| `/tmp/cell-public-pull-2`        | diagnostic_pass |                                   5 |
| `/tmp/cell-pull-images-1`        | diagnostic_pass |                                  19 |
| `/tmp/cell-pull-cache-faults-1`  | pass            |                                   7 |
| `/tmp/cell-pull-version-guard-1` | pass            |                                   2 |

The reader report uses executable SHA-256 `d176537e223e3b0c709af2bbc0d52a53d5d30cfabe79d5597f64385c128cdbb4`. It checks verified TLS, explicit additional trust roots, anonymous token scope, cross-origin credential stripping, downgrade rejection, bounded redirects and retries, body limits, stalled reads, corrupted content, and revalidation of saved plans. Proxy variables point to an unusable address to prove that ambient proxies do not control acquisition.

The final normal pull report uses host executable SHA-256 `bace137925ccc898fb639a7cf9d906ddc25bb41186f32aee1e5bf95256b8a36c`. The final fault report uses `5522464315881f2df5ff2ee5465d0334fc4af3747959d9b3574a159aeed710ab`. The separate public smoke report uses `47b95c4985ebe47f9fdf809779777ff1eab90b4a1f147206cdbbb544215fa37b`. The accepted pull also survives a disconnected client that never reads its mutation response. Fault tests kill the actual daemon after committed resolution, source transfer, and archive publication. They move the registry tag before restart, prune during the paused acquisition, and verify the original manifest without another tag lookup. They also complete a newer tag revision before an older pull resumes after daemon loss. The older completion cannot overwrite the newer alias. Corrupt committed plans fail before network access or builder launch.

The public smoke uses the product CLI and daemon, without the acquisition example or manual import. The pinned Alpine root is `sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8`, selecting Linux amd64 manifest `sha256:3e9b4b680bfc9fb5269227cffbd6d42be39fbf7c0b908123913864aa4447e764`. It acquired and prepared the image in 15.680 seconds, then ran `/bin/echo registry-works` in 3.098 seconds. A cached run after daemon restart took 2.998 seconds. Selected source content totals 3,802,926 bytes. These are single-run development measurements on host Linux 6.18.56, not comparative benchmarks.

The image catalog upgrades to schema 2 before accepting registry operations. An older executable with SHA-256 `bd215fe497c56cb9bf16075b64d30dc8121c34ffd62bd5641598e83129118766` rejected the upgraded catalog before opening the controller database. The current daemon reopened it successfully. This prevents an older pruner from deleting registry roots it does not understand. Explicit pulls leave controller schema 2 unchanged.

Reproduce the deterministic and public checks with fresh report directories:

```sh
cargo build -p cell-registry --example fetch --locked
uv run --no-project scripts/build_builder.py
cargo build -p cell-cli --locked
uv run --no-project scripts/test_registry_fetch.py --report-dir /tmp/cell-registry-reader-evidence
uv run --no-project scripts/test_registry_images.py --diagnostic-unjailed --report-dir /tmp/cell-registry-images-evidence
uv run --no-project scripts/test_pulls.py --diagnostic-unjailed --report-dir /tmp/cell-pull-evidence
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_pulls.py --cell target/faults/debug/cell --faults --diagnostic-unjailed --report-dir /tmp/cell-pull-fault-evidence
uv run --no-project scripts/smoke_pull.py --reference docker.io/library/alpine@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8 --diagnostic-unjailed --report-dir /tmp/cell-public-pull-evidence
```

The deterministic scripts require the existing `hello` and `nonroot` OCI fixtures. Public network access is required only for the public smoke. All VM results in this section use explicit diagnostic execution. Privileged containment qualification remains deferred.

Review added a regression for references whose default tag makes the normalized form longer than the input limit. Both forms now satisfy the 512-byte bound, so an accepted reference can be serialized and read after restart. A cache test reserves a full 385-object registry batch, verifies charged object and byte counts before and after publication, rejects a larger batch, preserves the four-object upload limit, and rejects competing quota growth. All 48 workspace Rust tests passed in `/tmp/cell-registry-pull-rust-6.log`. Clippy with warnings denied, formatting, Python syntax checks, and whitespace checks passed. The final CLI workflow also rejects unsupported IPv6 literal registry references before node lookup. A host Btrfs allocation failure interrupted earlier checks. Cargo package-cache cleanup restored space, and those failures are not counted as passing evidence.

Remaining work includes automatic acquisition during `run` with a durable parent creation request, explicit offline policy for cold runs, broader glibc and distroless compatibility, richer progress and error categories, and the later networking and remote-operation phases. Explicit pulls preserve their selection, but this does not yet prove cold creation retries across a moving tag.

## Automatic cold runs and durable creation requests

`cell run IMAGE` now acquires a missing registry image without a preceding pull or import. The default `--pull missing` policy uses a ready local image first. `--pull never` initiates no registry acquisition and fails clearly for missing local content. It can wait for an already accepted local import. The [registry contract](../docs/registry.md#automatic-acquisition-during-run) documents the request API and lifecycle.

The controller commits the original input, name reservation, and immutable child identity before acquisition. A waiting request has no application instance or VM attempt. Once preparation finishes, parent completion, instance configuration, and the original creation operation commit in one transaction. The prepared child remains a cache root until that transaction commits. The parent follows the selected child operation rather than looking up the mutable name again.

`cell inspect --request UUID` reads waiting, failed, cancelled, created, and removed creation results. `cell cancel UUID` prevents a waiting parent from creating an instance and releases its name and queue slot. Its child pull or builder can still finish and populate the cache. Cancellation after instance commitment returns a conflict with the instance UUID. Existing stop and remove commands own that instance's lifecycle.

The controller upgrades to schema 3 before accepting requests. Schema-1 resolved request tombstones remain retryable, and schema-2 named inputs retain the default `missing` policy without invented child jobs. Run requests reserve at most 128 names before instance creation. A full queue returns HTTP 503 without claiming the rejected ID. The same transaction checks pending names for both named and fully resolved creation APIs. Worker schema 1, image catalog schema 2, guest protocol 2, prepared metadata 2, builder protocol 2, and trusted bundle schema 4 remain unchanged by this step.

The final reports are:

| Report directory                       | Result          | Checks |
| -------------------------------------- | --------------- | -----: |
| `/tmp/cell-auto-runs-3`                | diagnostic_pass |     11 |
| `/tmp/cell-auto-runs-faults-4`         | diagnostic_pass |     18 |
| `/tmp/cell-public-cold-run-2`          | diagnostic_pass |      4 |
| `/tmp/cell-auto-run-images-1`          | diagnostic_pass |     19 |
| `/tmp/cell-auto-run-prepared-1`        | diagnostic_pass |     17 |
| `/tmp/cell-auto-run-retries-1`         | diagnostic_pass |     18 |
| `/tmp/cell-auto-run-cache-faults-1`    | pass            |      7 |
| `/tmp/cell-run-intent-version-guard-1` | pass            |      2 |

The final normal and public cold-run reports use executable SHA-256 `7fa7ae99de1f84a4788efff781c8e4ad7eda523630d2164c7d5c097c7c5cfa5a`. The final fault report uses `fb8e54cdc644eb94bacea02cc30646a5ba45b0c1513428928e8a3d2d3f1d983f`. Each driver copies its executable into its private state directory before starting, so concurrent rebuilds cannot change a running test.

The deterministic normal workflow verifies automatic acquisition and execution, committed parent and child selection, offline reuse, immutable pull policy, validation before network side effects, retry after restart and eviction, cancellation, terminal acquisition failure, and request inspection. Cancelled and failed parents release their names while retaining original outcomes. A completed retry never reacquires its image or launches another attempt after removal.

The fault workflow also verifies these boundaries:

- Parent acceptance survives daemon loss before the first child registry operation, with the same child ID on retry.
- A child request ID bound to a different reference cannot supply the parent's image. Adoption uses the same input-validation path as starting that child.
- An offline run can wait for its selected local preparation while collection runs, without any registry access.
- Lost mutation responses, concurrent retries, reserved-name conflicts, daemon loss, and tag changes after resolution, transfer, and archive publication preserve one creation and the original manifest.
- A completed child remains protected while the parent waits to create its instance. A newer pull replaces the tag, collection evicts that replacement, the daemon crashes during collection, and recovery preserves the original child's artifacts. The parent still launches the original image after its requested alias has disappeared.

Controller fault checkpoints return pending progress without blocking the actor. Lifecycle reads and cancellation remain available while those checkpoints hold creation. Existing preparation supervisors retain independent ownership of builder resources.

The separate public smoke starts with an empty node and invokes one `cell run` command against Alpine root `sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8`. It selects Linux amd64 manifest `sha256:3e9b4b680bfc9fb5269227cffbd6d42be39fbf7c0b908123913864aa4447e764`, prints `registry-works`, and exits zero. Cold acquisition, conversion, and execution took 18.359 seconds. A `--pull never` run after daemon restart took 3.184 seconds. These are single-run development measurements on host Linux 6.18.56. The guest assets and fixture digests are the same as the preceding registry step.

The schema guard test runs an actual older schema-2 executable against the upgraded controller. It exits with `unsupported database schema 3`, while the current daemon reopens that state successfully. This prevents an older daemon from ignoring pending name reservations or collecting a waiting parent's prepared image.

Reproduce with the existing `hello` and `nonroot` OCI fixtures, the schema-4 builder bundle, and fresh report directories:

```sh
cargo build -p cell-cli --locked
uv run --no-project scripts/test_auto_runs.py --diagnostic-unjailed --report-dir /tmp/cell-auto-run-evidence
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_auto_runs.py --cell target/faults/debug/cell --faults --diagnostic-unjailed --report-dir /tmp/cell-auto-run-fault-evidence
uv run --no-project scripts/smoke_run.py --reference docker.io/library/alpine@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8 --diagnostic-unjailed --report-dir /tmp/cell-public-cold-run-evidence
```

All 52 workspace Rust tests passed in `/tmp/cell-auto-run-rust-5.log`. Four new store tests cover atomic creation handoff, name and request ownership, terminal cancellation and failure, and queue admission without binding a rejected ID. Clippy with warnings denied, formatting, Python syntax checks, and whitespace checks passed. The normal executable was restored after all-feature checks. All VM evidence here is diagnostic execution with real KVM. Privileged containment qualification remains deferred.

Automatic acquisition and explicit offline behavior are implemented. Broader glibc and distroless compatibility, extended filesystem metadata, additional malformed-input and interruption coverage, richer error categories, and the remaining phase-two closeout gates still need work. Networking, volumes, remote control, tunnels, and clustering remain later milestones.

## Real-image compatibility and filesystem metadata

The repository now locks upstream Alpine, Debian trixie slim, and distroless base Debian 13 nonroot images in [compatibility.json](../compatibility.json). The lock records immutable registry roots and selected Linux amd64 manifests. Upstream provenance is the [Debian official image](https://hub.docker.com/_/debian) and [Google distroless project](https://github.com/GoogleContainerTools/distroless). The VM reports establish compatibility for the locked inputs and exercised applications.

`scripts/build_compat_fixtures.py --fetch` acquires missing pinned bases through the existing native registry reader. Subsequent builds verify the cached content without registry access. The host does not unpack base layers or run their executables. Alpine retains its selected upstream manifest. Debian and distroless append one layer containing the repository-owned probe and metadata fixtures, while preserving their base filesystem layers and user defaults.

The derived fixtures are:

| Fixture            | Manifest imported into Cell                                               |
| ------------------ | ------------------------------------------------------------------------- |
| Alpine musl        | `sha256:3e9b4b680bfc9fb5269227cffbd6d42be39fbf7c0b908123913864aa4447e764` |
| Debian glibc       | `sha256:763b85dd8f8223a04f1318b26db539144ba01d9d84ab3c42dff6f754a1255668` |
| Distroless nonroot | `sha256:d70c263361815c650ea16fb6fe978146d862a45e949207e60fa87fcd80dcecd7` |

The trusted C probe source has SHA-256 `a073495067555d2b07b84fe93706db611d6440bbfeda2084b00a62eab8a957a3`. GCC 15.3.0 produced executable `c3d50d28ce79a33950a7a7228cc6a5fb5ae12959927ebbebecb0e4b52a7fef3d`. Its ELF interpreter is `/lib64/ld-linux-x86-64.so.2`, its only needed library is `libc.so.6`, and it has no RPATH. Both glibc bases report runtime version 2.41. The distroless fixture retains UID/GID 65532 and has no `/bin/sh`. The probe's required GLIBC symbol versions are 2.2.5, 2.3, 2.33, 2.34, and 2.4. Receipts capture these requirements and the compiler identity so builds do not silently adopt a different executable. `patchelf` is now available in the flake; Rust remains on the host toolchain.

The compatibility suite uses the public CLI to import and run each fixture. Its 19 checks cover finite commands with actual exit zero, two concurrent long-running applications per image, inherited exec identity and working directory, independent private writes, unchanged cached application bytes, daemon restart with the same supervisor and VMM identities, graceful SIGTERM exit 23, image retention after removal, and final collection to zero charged bytes. Exec of `/bin/sh` in distroless fails without stopping its main application. Successful application launch reports running with no invented readiness signal.

The glibc fixtures also verify a file owned by UID 1001 and GID 1002, mode 0644, modification time zero, two names for the same inode, a symbolic link, and the PAX `SCHILY.xattr.user.cell` value `preserved`. These survive umoci materialization, ext4 population, and the application overlay. Earlier builder checks cover whiteouts and opaque directories. ACLs, capabilities, and security labels remain unqualified. No materialization recipe, bundle schema, guest protocol, or runtime implementation changed during this step.

Both `/tmp/cell-compatibility-1/report.json` and `/tmp/cell-compatibility-2/report.json` report `diagnostic_pass` with 19 checks against executable SHA-256 `7fa7ae99de1f84a4788efff781c8e4ad7eda523630d2164c7d5c097c7c5cfa5a`. The second report adds artifact sizes and hashes, the full guest bundle, driver SHA-256 `0047b40a4e3cf42662c3a69f758a5ef3015613b6169a0776eefbb49eed2421ee`, and lock SHA-256 `41a9f6a3ae685abb24b5f67fed71ee193a5c18d6ef84f24da7730760905eebc3`.

These repeated development measurements use fresh node state, Linux 6.18.56, the existing schema-4 guest bundle, Firecracker 1.17.0, application RAM 128 MiB, and private writable disks 64 MiB. Cold import starts from verified local OCI blobs and includes upload and conversion. Warm times measure detached application launch using the cached prepared image. They exclude registry download and are not comparative benchmarks.

| Fixture    | Cold import, run 1 / run 2, seconds | Warm launches, run 1, seconds | Warm launches, run 2, seconds | Application disk, MiB |
| ---------- | ----------------------------------- | ----------------------------- | ----------------------------- | --------------------: |
| Alpine     | 11.813 / 11.720                     | 2.868 / 3.019                 | 2.880 / 2.922                 |                    32 |
| Debian     | 21.910 / 22.578                     | 4.474 / 4.630                 | 4.363 / 4.415                 |                   135 |
| Distroless | 15.348 / 15.615                     | 3.303 / 3.336                 | 3.308 / 3.228                 |                    58 |

Charged cache usage after each completed case is 149,544,960, 320,974,848, and 391,323,648 bytes respectively. Each value is cumulative for that node. All writer reservations and leases are zero at those observation points. Final `image prune --all` returns charged usage to zero after every application has been removed.

The separate fixture check found a cross-filesystem output bug: hard-linking cached source blobs into an output on another filesystem failed with `EXDEV`. The builder now copies opaque blobs for that case and verifies their hashes before publishing. Receipt publication is atomic, and rerunning after layout publication can reconstruct a missing receipt only after verifying the expected content. `/tmp/cell-compat-fixture-recovery-2/report.json` passes six checks, including actual cross-filesystem copying, identical repeated offline output, missing-receipt recovery, and rejection of changed receipts and damaged layouts without overwriting them. The test points the acquisition reader at a nonexistent executable and sets unusable proxy addresses. The fixture-builder SHA-256 is `ba8a298e78aa97eb6e1587d31c97af1a7c06cb25746173024e49d4c7939b889c`.

Reproduce with the [README compatibility commands](../docs/development.md#verify-real-image-compatibility). Both VM runs finished with no remaining test VMM or supervisor processes. Nix formatting, Python syntax checks, and whitespace checks pass. Rust sources did not change in this step; the previously recorded workspace checks apply to the unchanged runtime executable. Broader malformed-input, resource-exhaustion, interruption, and phase closeout work remains open. Networking follows that work, while jailed host qualification stays deferred.

## Malformed inputs and preparation storage limits

`scripts/test_image_inputs.py` drives the real daemon and builder through the public image-import CLI. It first converts a valid control, removes that image through public collection, and then submits invalid inputs. Each case must record a failed preparation, confirm builder resource removal, publish no prepared image, create no application instance, and preserve an unrelated host sentinel's contents and inode. Remaining content-addressed artifacts must match only the known source archive hashes. Final collection removes those sources and returns charged and reserved cache bytes and outstanding leases to zero.

`/tmp/cell-image-inputs-2/report.json` passes the initial 24 cases. `/tmp/cell-image-inputs-3/report.json` passes all 28 cases in the final driver, whose SHA-256 is `cd7d65c79a5e7d76a13dc5632a2ff5c7f027172eeddf9343dca38cffeaf7cf97`. Both reports use the unchanged host executable `7fa7ae99de1f84a4788efff781c8e4ad7eda523630d2164c7d5c097c7c5cfa5a`, Linux 6.18.56, and the same schema-4 builder bundle as the compatibility checks. The reports retain each source hash and size, expected diagnostic, preparation record, CLI error, builder serial tail, and elapsed import time.

The final cases cover:

- Relative traversal, absolute paths, symbolic links, hard links, FIFOs, duplicate entries, Docker-save input, and unexpected files in the outer transport archive.
- Incorrect layout versions, ambiguous image selection, missing configuration and layer blobs, unsupported SHA-512 identities, descriptor sizes, and digest mismatches.
- Unsupported image architecture and OS features, unsupported compression, incorrect uncompressed DiffIDs, malformed tar checksums, and excessive layers.
- Invalid process environment, oversized JSON, index nesting, declared expansion, entry counts, actual stream expansion, and full builder work storage.

The entry-count fixture contains 100,001 empty entries and fails before umoci. A separate compressed fixture contains 1 GiB plus 4,096 bytes of empty tar padding. Its 4,700,160-byte transport archive exercises actual decompression and fails with `expanded layer byte limit exceeded` before unpacking. That import took 3.742 seconds. Fixture generation streams the zeros and hashes their complete uncompressed content without allocating a gigabyte on the host.

The full-storage fixture contains one 600 MiB file. Its complete expanded layer is below the 1 GiB stream limit, but it cannot fit on the 512 MiB work disk. Its 2,754,560-byte transport archive passes descriptor and DiffID verification, then umoci reports `no space left on device`. Preparation fails without publishing partial output and releases its owned disks. That import took 4.010 seconds. The CLI currently reports the external tool's exit status; the detailed cause remains in the builder serial log. Richer external-tool diagnostics remain an open task.

An initial verifier incorrectly expected the content cache to be empty immediately after failure. Verified transport archives intentionally remain until collection. The corrected check allows only source archive identities and still rejects any generated artifact or prepared-image publication. That first failed verifier run is not counted as passing evidence.

Reproduce with fresh report directories:

```sh
nix develop
cargo build -p cell-cli --locked
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/test_image_inputs.py --diagnostic-unjailed --report-dir /tmp/cell-image-input-evidence
```

No Rust or guest runtime code changed in this step. Python syntax and whitespace checks pass. All VM checks use explicit diagnostic execution. Application-layer link confinement, the actual builder timeout, remaining interruption boundaries, and complete phase closeout remain open. These results do not close the broader adversarial-input task by themselves.

## Supervisor sessions, builder timeout, and layer confinement

A real stopped-VMM test exposed a diagnostic lifecycle bug. The launchers created separate process groups in the daemon's session. When the daemon died with a stopped VMM in the group, Linux sent kernel-generated `SIGHUP`, killing the supervisor before its deadline. The first two timeout runs failed after 6.415 and 7.907 seconds. The second run's process/signal trace, `/tmp/cell-builder-timeout-trace.*`, records the kernel signal. This is the [orphaned stopped process-group behavior documented by Linux](https://man7.org/linux/man-pages/man2/setpgid.2.html).

New diagnostic application and builder supervisors now call the safe Rustix `setsid` API before spawning a VMM. Their launchers allow the child to create that session instead of making it a process-group leader first. Each supervisor and its VMM occupy a session separate from the daemon. [Linux setsid semantics](https://man7.org/linux/man-pages/man2/setsid.2.html) explain why the child must not already be a process-group leader. The change uses no unsafe Rust or additional executable dependency. It applies to newly launched diagnostic supervisors; the jailed launch path is unchanged.

The application regression freezes Firecracker with `SIGSTOP`, kills and restarts the actual daemon, and confirms that the same supervisor and VMM remain live. The VMM remains stopped until the test sends `SIGCONT`. The original application attempt then executes a command, stops normally, and releases its resources. Assertions inspect live process identities, session IDs, and stopped state, rather than relying on stored status alone.

The builder regression freezes Firecracker after durable source resolution, disconnects the importing client, and restarts the daemon. It preserves the original helper and VMM identities until the unchanged production deadline. The import fails with `image preparation deadline expired` after 182.287 seconds from submission, including pre-boot setup. The supervisor kills and reaps the stopped VMM, exits, and the controller removes its owned input and disks. Retrying the same request returns that original failure without relaunch. A new request gets a distinct preparation and attempt, converts successfully, and runs `works`. While the builder was frozen, `ps`, image inspection, exec on another application, and stopping that application took 0.004, 0.004, 0.074, and 0.213 seconds respectively.

External-tool failures now include a bounded stderr tail through the existing preparation error and CLI. The builder drains the whole pipe while retaining the final 4 KiB, then escapes control characters before emitting diagnostics. Two Rust tests exercise a successful tool with warnings and an actual failing child producing 256 KiB of stderr followed by a forged protocol marker and terminal escape. The latter must finish, retain its final cause, remain bounded, and emit no literal control characters. The full-work-disk VM case now verifies `no space left on device` in both the CLI response and builder serial output.

Layer confinement uses a dedicated trusted guest built with `--unpacker-wrapper guest/umoci-check`. The wrapper runs the same pinned umoci binary as `/sbin/umoci.real`. Before and after unpacking, it compares content hashes, inode identity, link counts, ownership, mode, size, and modification time for `/work/escape-sentinel`, `/work/oci/index.json`, `/input/image.tar`, and `/sbin/cell-builder`. This measures writable staging, source metadata, input, and runtime files outside the image root inside the builder VM. The host still receives opaque application layers.

All seven focused cases preserve these witnesses. Absolute symlinks, parent-relative symlinks, and symlink chains successfully create and expose their payload inside the application root. Hard links aimed at the builder's parent or absolute sentinel fail because the target is absent inside that root. Parent-containing and absolute member names also remain confined; the pinned unpacker normalizes these into the image, and the application reads the expected image payload. For noncanonical member names, the test permits either rejection or demonstrated confinement. Ordinary in-image symlink cases must succeed. Every case confirms cleanup and collection, and the final check rehashes the trusted guest assets.

The final reports are:

| Report directory                    | Result          | Checks |
| ----------------------------------- | --------------- | -----: |
| `/tmp/cell-supervisor-session-1`    | diagnostic_pass |      4 |
| `/tmp/cell-builder-timeout-3`       | diagnostic_pass |      6 |
| `/tmp/cell-layer-links-3`           | diagnostic_pass |      7 |
| `/tmp/cell-image-inputs-5`          | diagnostic_pass |     28 |
| `/tmp/cell-session-cli-1`           | diagnostic_pass |     17 |
| `/tmp/cell-session-image-faults-2`  | diagnostic_pass |     18 |
| `/tmp/cell-session-compatibility-2` | diagnostic_pass |     19 |

Normal reports use host executable SHA-256 `ffbc18e19dbd694e887c48d8c4859393c14e3fe0f072e10ecda18366095bd479`. The timeout and image fault reports use the explicit fault executable `10702563d585e5a8e78637bb41846ff85f8053232282d265345995a13916b981`. All use Linux 6.18.56. The prepared-application CLI regression retains its fixture identity in its report. The timeout report captures the earlier immutable guest bundle it started with, including builder `8c89a85ca23d467d8e9ea35c214f29b03708e5893b77b1ed079a27b665974b6c` and runtime `f7c205ba7af536da90653cafc53bf8ba778859db3d488f1b5bbbf92efc135d03`.

Final guest artifacts used by the repeated image-input, compatibility, and image-fault checks are:

| Artifact                             | SHA-256                                                            |
| ------------------------------------ | ------------------------------------------------------------------ |
| Kernel, both bundles                 | `c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92` |
| Ordinary builder                     | `c3de7a9ca6adc81d37702ebb95407c724d9b49d04efd07f46c2a77c73acf73e8` |
| Ordinary runtime                     | `62aac4d2d2283b268248720370d0270c3d54a16c993db557c3368a2c284fb1fc` |
| Instrumented builder for link checks | `a86e4eaaa2f67341d9fa58053cf4d5846ebbc053f5fd0b7f87b4dfb73912ed13` |
| Instrumented bundle's runtime        | `ae1ca6a94e6bfd157c467c2a4b6f3c20851c6a073963e56ca4e001704fb9f32b` |

Both bundles contain builder executable `87f84aeb6730fc6d0959287b1e778f339b32d199c5685a412731f458b20d4063`. Bundle schema 4, guest and builder protocol 2, prepared metadata 2, and materialization recipe `cell-builder-0.1.0/umoci-0.6.0/ext4-5` remain unchanged. Artifact fingerprints distinguish rebuilt tools and guest filesystems in conversion identities. Final acceptance was repeated after rebuilding the guest so the evidence matches those exact files.

Reproduction commands are in [the image preparation guide](../docs/development.md#verify-image-preparation). All 54 workspace Rust tests pass in `/tmp/cell-supervisor-session-rust-3.log`. Clippy with warnings denied passes in `/tmp/cell-supervisor-session-clippy-3.log`. Rust and Nix formatting, Python syntax checks, and whitespace checks pass. The normal host binary was restored after all-feature checks. The earlier failed timeout runs are retained as bug evidence and are not counted as passing checks.

A separate networking prerequisite smoke succeeded in an isolated user/network namespace: `unshare --user --map-root-user --net` permitted TAP creation and deletion and an nftables table lifecycle. `/tmp/cell-network-prerequisites-1.log` records the result. This provides a development environment for the next networking work without changing the host's interfaces or firewall rules. Remaining phase-two closeout tasks stay in [todo.md](../todo.md), and jailed host qualification remains deferred.

## Whole-preparation deadline and descendant ownership

[Pipeline qualification](builder-pipeline.md) records the current independent
300-second worker guard, terminal tree reaping, controller restart adoption,
and conservative recovery after guard loss. Both complete production-deadline
runs pass with frozen workers and stopped controllers. A ready worker snapshot
cannot bypass the deadline or authorize cleanup before the guard finishes.
Controller schema 21 fences older controllers; worker journal, guest bundle,
and recipe versions remain unchanged from the metadata-policy build.

The final host build passes 75 checks across seven suites with an extended
process observer and 274 ended recorded identities. The separate existing
image interruption suite passes 18 checks with its narrower 15-identity
ledger. The combined 93 checks include 31 input rejection cases, unchanged
formatter and VMM deadlines, concurrency limits, worker loss, guard loss,
stable request replay, and fresh image-based execution after failure.
All 209 Rust tests, Clippy, formatting, Python syntax, whitespace, and the
24 protocol-table checks pass. Exact artifacts, commands, report paths, and
audit scope are in the qualification page. The broader admission, recovery,
and phase-closeout checklists remain open.

## Shared application and builder reservations

[Admission qualification](builder-admission.md) reproduces an application
consuming disk space already promised to a paused builder. The corrected
accounting shares memory and future disk reservations across applications,
builders, management VMs, and volume provisioning. Pending applications keep
builders queued until capacity is released. Unknown builders retain both
budgets, and unreadable ownership blocks admission while preserving stop and
receipt replay.

The final build passes 12 isolated namespace checks and 99 regression checks
for concurrency, restart policies, finite jobs, named volumes, stopped copy,
and image rejection. Six reports provide 100 checks with 291 ended recorded
identities; stopped copy contributes 11 checks with separately audited
provenance and no equivalent process ledger. All 211 Rust tests and the static
checks pass. The qualification page records exact hashes, commands, and scope.
The remaining formatter-lifetime and concurrent-upload interactions stay open
in the resource and recovery checklist.

## Application private-disk formatter ownership

[Formatter qualification](application-formatter.md) reproduces removal of an
application whose untracked formatter still holds its deleted backing file.
Application disk group receipts now record the formatter before authorizing
native execution. Stop, timeout, and supervisor loss retain ownership until
known writer termination. An unobserved spawn keeps pending cleanup and cannot
be collected within the same host boot.

Live checks cover the unchanged 60-second invocation budget across a controller
restart halfway through formatting, cancellation without a fabricated guest
result, failure replay, native exit status, fresh execution, and all three
formatter authorization boundaries. A real preceding executable demonstrates
upgrade refusal before either database changes, adoption after legacy
preparation completes, and downgrade rejection. The qualification page records
regressions, artifact hashes, exact commands, and the narrower scope of reports
without a complete process ledger.

At this stage, concurrent artifact uploads against future disk promises remained
open. These formatter results do not complete the broader resource, recovery, or phase
closeout checklist.

## Artifact upload promises and cached-source replay

[Upload qualification](upload-admission.md) reproduces an artifact writer
spending capacity promised to an application. New staging allocations now use
controller admission and remain reserved until their blocking allocation ends.
Preallocated blocks replace future promises before reception. Cached objects
are pinned and verified without a staging copy, preserving known request
replay when resource ownership is unreadable. Incoming bytes still require
length and checksum verification.

The final build passes 31 core checks with 50 ended recorded process identities,
plus 12 cache and 19 OCI workflow regression checks. The two legacy regression
reports lack their own driver hash and complete process ledger; the combined
audit preserves that narrower scope. The 120-second deadline, retained ownership
after HTTP timeout, exclusive shutdown, failed checksums, unknown builders,
and fresh execution after controller loss all pass. All 218 Rust tests, Clippy,
formatting, Python checks, whitespace, and 25 protocol-version checks pass.
The qualification page records hashes, commands, reports, and five negative
audit cases.

At the end of the upload step, registry acquisition still had a separate
temporary-space check. The following qualification closes that interaction;
the remaining interruption and phase-wide release checks stay open.

## Registry acquisition promises and worker lifetime

[Registry admission](registry-admission.md) reproduces a source acquisition
using space already promised to a paused application. Each active acquisition
now reserves 256 MiB of memory and 2 GiB of temporary disk alongside managed
work. Service publication memory also participates in acquisition admission.
An acquired event cannot release its worker budget or slot before actual
thread termination. Its archive pin remains through the join and persistence
of a durable pull root, which protects the subsequent preparation handoff.

The final fault build passes 19 registry checks and 15 shared-admission checks
with 70 ended recorded process identities. The source-selection, actual
thread-end, archive-prune, shutdown-lock, and partial-download checks pass.
Graceful shutdown cancelled a pending network read in 0.007 seconds. A restart
completed the original selected image after another tag change. Six altered
evidence reports are rejected by the registry audit. Public pull and automatic
cold-run regressions add 46 passing checks with the narrower provenance scope
of their legacy reports. All 219 Rust tests, Clippy, and static checks pass.
The qualification page records executable identities, commands, and unchanged
persistent versions. The wider recovery and phase-release gates remain open.
