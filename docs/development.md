# Development and verification recipes

These recipes describe available build and acceptance drivers. Evidence stays tied
to its source and artifact identity. The current source tier passes 459 Rust tests,
with one native test ignored, five installer bootstrap tests, and three
scratch-placement tests. Clippy, formatting, version metadata, and documentation
links also pass. See
[the source report](../verification/alpha-setup.md).

The [alpha candidate](../verification/alpha-native.md) also has native installation,
application, SSH, upgrade, compatibility, and two-worker evidence. Its 105 checks
include normal persistent-storage acceptance. Physical-host and broader storage
fault qualification retain their separate limits. Use `scripts/test_alpha.py` for
bounded installed application acceptance, or `scripts/test_alpha_candidate.py`
for the full candidate suite including volumes.

## Choose a check tier

Use the host Rust toolchain inside `nix develop`. Python tools use `uv` and the
standard library. Ruff is pinned to 0.17.0 in the project configuration.

```sh
uv run --no-project scripts/dev.py --tier fast
uv run --no-project scripts/dev.py --tier source
uv run --no-project scripts/dev.py --tier runtime -- uv run --no-project scripts/test_guest.py --diagnostic-unjailed --report-dir /tmp/cell-guest-evidence
```

The fast tier checks formatting, imports, documentation links, and the generated
version table. The source tier adds Clippy, tests, and a normal CLI rebuild.
The runtime tier runs only the explicitly supplied driver. It does not select a
host, provision infrastructure, or infer permission for privileged execution.

To choose disposable storage, pass `--scratch-root PATH` to `scripts/dev.py`, or
set `CELL_TEST_SCRATCH_ROOT` for an individual driver. Report paths remain explicit
and separate from disposable state. Drivers retain their previous default storage
when no override is supplied. Cross-filesystem cases must use distinct filesystems.

In Python drivers, `scratch.mkdtemp(default_dir=...)` and
`scratch.TemporaryDirectory(default_dir=...)` allow the environment to select the
workspace filesystem. Explicit `dir=` and `root=` take precedence over that
setting. Use an explicit directory for staging files that must share a filesystem
with their publication target. This keeps atomic hard-link and rename publication
valid even when the test workspace is in RAM.

For fresh source output with recorded identities and explicit logs:

```sh
uv run --no-project scripts/check_workspace.py --offline --report-dir /tmp/cell-source-report --build-root /dev/shm --test-root /run/user/$(id -u)
uv run --no-project scripts/audit_source_report.py --report-dir /tmp/cell-source-report
uv run --no-project scripts/check_docs.py
```

The report directory must be new. `LIBCLANG_PATH`, Cargo cache settings, compiler
selection, and host dependencies come from the invoking environment. Source
reports do not establish native-release compatibility or physical-host readiness.
Use `--historical` when auditing an older report without comparing its fingerprints
to the current checkout. Keep older reports and logs unchanged.

## Build and check the host

Use the host Rust toolchain, version 1.98 or newer. The locked Nix environment supplies Firecracker, jailer, image utilities, and the pinned test guest assets.

```sh
nix develop
cargo build --workspace --locked
cargo run --locked -- doctor
cargo run --locked -- doctor --json --storage-path /var/lib/cell
```

Choose an existing storage directory for the last command. `doctor` does not create it or change permissions. It creates and releases an empty KVM VM to check virtualization access.

Exit status `0` means all prerequisite checks passed for the current process. Status `1` means at least one check failed. Status `2` means command usage or output failed. A passing report still requires a real jailed boot to establish host qualification.

The doctor checks the current process's privileges. Running it as an ordinary user can pass KVM checks and fail jailer permissions. Routine CLI operations use the selected daemon socket. Privileged installation is an explicit separate step.

## Run the jailed smoke test

On a Linux x86-64 systemd host with KVM and root privileges, enter the development environment under the intended privileged execution identity, then run:

```sh
uv run --no-project scripts/smoke.py --report-dir /tmp/cell-jailed-evidence
```

Use a new report directory for each run. The script does not escalate privileges. It exits `77` with `BLOCKED` when prerequisites are missing, and `1` when a test fails. Neither counts as a pass.

The test starts two guests in sequence. The first writes a marker to a private ext4 disk and shuts down. The second mounts that disk read-only and verifies the marker. Both use the actual jailer with default seccomp filtering and systemd resource limits. The host never mounts or uses `debugfs` to inspect guest-modified filesystems.

The script removes its transient resources after confirmed termination. If termination cannot be confirmed, it retains the disk files and reports the owning unit for diagnosis. A report directory contains boot logs, artifact checksums, and the test result.

For guest-development diagnostics on a host with KVM but without jailer privileges:

```sh
uv run --no-project scripts/smoke.py --diagnostic-unjailed --report-dir /tmp/cell-guest-evidence
```

This explicit mode tests guest boot and disk behavior. Its report says `diagnostic_pass`; it does not satisfy jailed execution, cgroup containment, or phase-one acceptance. The default test never falls back to this mode.

The guest kernel comes from a fixed upstream Firecracker CI artifact, verified by its hash in `flake.nix`. Static BusyBox comes from the locked Nix package set. These are trusted development fixtures, not user-supplied images.

The trusted guest build recipe also pins filesystem configuration and formatter
identity, normalizes trusted staging metadata, and remaps Rust source paths.
See [guest reproduction and clean setup](../verification/reproducible-guests.md)
for independent build comparisons and a fresh-build existing-image workflow.

## Build the prepared application and test the agent

Install the musl target in the host Rust toolchain, then build inside the development shell:

```sh
rustup target add x86_64-unknown-linux-musl
nix develop
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/test_guest.py --report-dir /tmp/cell-application-evidence
```

The builder compiles a static `cell-agent` and publishes `fixtures/hello/prepared.json`. Its manifest records compatibility, checksums, sizes, and application arguments. Rebuilding unchanged inputs reuses the fixture. Changed inputs publish new immutable artifact files and replace the manifest atomically; prior artifact files remain available.

The application test boots two isolated copies and checks private writable overlays, readiness, logs, and exec. It deliberately loses an exec response and retries the creation request, then verifies that the side effect occurred once. Additional guests check a known exit code, an ignored termination signal, and a missing executable. The agent uses bounded, versioned messages over vsock and leaves exit results available until the host acknowledges them or its result-retention deadline expires.

The default test requires the jailer and systemd. To verify guest behavior while privileged host validation is unavailable:

```sh
uv run --no-project scripts/test_guest.py --diagnostic-unjailed --report-dir /tmp/cell-application-diagnostic
```

This mode is recorded as `diagnostic_pass`. It establishes guest behavior, not host containment. Both test scripts use only the Python standard library.

Controller persistence uses local SQLite with WAL and full synchronous commits. A separate worker journal records host boot identity, attempt identity, and supervisor identity. Creation retries reuse their original attempt and operation; removed instances retain request tombstones. An independent supervisor publishes application results durably before acknowledging guest shutdown.

## Try the local CLI with a trusted fixture

Build the host executable and fixture inside `nix develop`, then start a diagnostic daemon in a private directory:

```sh
cargo build -p cell-cli --locked
uv run --no-project scripts/build_fixture.py
cell_state=$(mktemp -d /var/tmp/cell-demo.XXXXXX)
target/debug/cell --socket "$cell_state/api.sock" daemon \
	--state-dir "$cell_state" --diagnostic-unjailed
```

Keep that daemon in one terminal. In another terminal with the same development environment, select its printed or chosen directory and run:

```sh
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock run -d \
	--name hello --prepared ./fixtures/hello/prepared.json
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock ps
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock inspect hello
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock exec hello -- echo works
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock logs -f hello
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock stop hello
target/debug/cell --socket /var/tmp/cell-demo.EXAMPLE/api.sock rm hello
```

Replace the example directory with the directory created in the first terminal. The daemon and socket directories must be owned by the invoking identity and private. Setup rejects shared directories and existing regular files at the socket path.

`run` without `-d` follows output and returns a known application exit code. Ctrl+C requests a normal stop for a foreground run. Ctrl+C on `logs -f` closes the viewer and leaves the application running. Application and serial logs each retain 64 KiB with byte offsets and explicit truncation reporting. Use `logs --serial` for guest boot and VMM diagnostics. Noninteractive exec retains up to 4 KiB from each output stream and reports truncation.

Creation and exec commands accept `--request-id UUID` for a deliberate retry. The CLI prints the request identity before submission. A connection failure does not change the selected endpoint or automatically create a new attempt. If the VMM disappears without a confirmed application result, `inspect` reports an unknown outcome and the worker does not rerun it.

## Install a native node

Build the [node archive](packaging.md), then follow [installation and upgrades](installation.md).
The archive includes its standalone Python installer and verifier. Installation
requires an expected archive SHA-256. Release files use immutable content-based
paths, and updates retain dependencies belonging to running VMs and publishers.

Diagnostic user-service installation now has real systemd and KVM acceptance.
Use `cell --socket PATH up --user --unit NAME.service` to start an installed
user controller. The default `cell up` still selects the system service.
Neither path follows a saved remote context or silently selects diagnostic mode.
System-manager installation, jailed containment, logout, and host reboot remain
separate qualification boundaries.

## Run the complete application workflow test

```sh
nix develop
cargo build -p cell-cli --locked
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/test_cli.py --report-dir /tmp/cell-cli-jailed-evidence
```

The default test requires root, KVM, systemd, and the jailer. It starts a temporary daemon and drives the actual CLI through import, run, inspect, exec, logs, daemon restart, VMM failure, stop, and removal. It also drops mutation responses and checks request deduplication. Reports include executable and prepared-manifest checksums.

Without host privileges, run the same functional checks explicitly as diagnostics:

```sh
uv run --no-project scripts/test_cli.py --diagnostic-unjailed --report-dir /tmp/cell-cli-diagnostic-evidence
```

The diagnostic report does not establish jailer or cgroup enforcement. Failed runs preserve their report and any state whose cleanup was not completed. A successful run checks that instance and attempt directories are empty before removing its temporary state.

## Test crashes and containment

Build the separate fault-test executable, then run the crash suite:

```sh
nix develop
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_faults.py --report-dir /tmp/cell-fault-jailed-evidence
```

This suite kills the daemon after resource reservation, before supervisor launch, after VM startup, and during deletion. It checks that recovery preserves the attempt identity and that interrupted deletion finishes using a durable termination proof. It also tests a stalled agent connection, a full private disk, excessive application logs, and ten create/stop/remove cycles. The normal executable has no fault checkpoint controls.

The same functional suite can run explicitly without the jailer:

```sh
uv run --no-project scripts/test_faults.py --diagnostic-unjailed --report-dir /tmp/cell-fault-diagnostic-evidence
```

A diagnostic supervisor that disappears before recording the VMM's process identity leaves termination uncertain. The worker retains storage in that case. Native recovery uses the attempt's systemd service and cgroup as the additional authority.

Run the separate containment suite on a privileged host:

```sh
uv run --no-project scripts/test_containment.py --report-dir /tmp/cell-containment-evidence
```

It checks actual cgroup limits and the VMM's effective UID before applying memory pressure or starting a guest process flood. A second VM must remain responsive. It also attempts to connect to the API and VM sockets from a different, unprivileged UID. Host process limits count supervisor and VMM tasks; guest processes consume the VM's fixed memory allocation. This test has no unjailed mode and has not yet passed on a privileged host.

## Run a local OCI image

New CLI runs default to public egress, which requires [node networking prerequisites](networking.md#egress-policy). On an unprivileged development node, set `export CELL_EGRESS=none` in the client shell to run isolated guests. Exec and TCP publication still work.

Build the guest bundle and a local OCI fixture:

```sh
nix develop
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
cargo build -p cell-cli --locked
```

Start the development daemon in one terminal:

```sh
mkdir -m 700 /var/tmp/cell-oci
./target/debug/cell --socket /var/tmp/cell-oci/api.sock daemon --state-dir /var/tmp/cell-oci --guest-assets "$PWD/fixtures/builder/builder.json" --diagnostic-unjailed
```

Run the image from another terminal in the development environment:

```sh
./target/debug/cell --socket /var/tmp/cell-oci/api.sock image import ./fixtures/oci/hello.oci.tar --name hello
./target/debug/cell --socket /var/tmp/cell-oci/api.sock image ls
./target/debug/cell --socket /var/tmp/cell-oci/api.sock image inspect hello
./target/debug/cell --socket /var/tmp/cell-oci/api.sock run --name hello-once hello
./target/debug/cell --socket /var/tmp/cell-oci/api.sock logs hello-once
./target/debug/cell --socket /var/tmp/cell-oci/api.sock inspect hello-once
./target/debug/cell --socket /var/tmp/cell-oci/api.sock rm hello-once
```

`run` prints `works` and returns zero. The daemon prepares the application disk automatically. Directory input, such as `./fixtures/oci/hello`, is also supported. See the [image contract](images.md) for selection, overrides, limits, cache behavior, and recovery.

Named runs persist their requested image name and selected OCI manifest with the resolved instance configuration. Reuse `--request-id UUID` to observe the original creation after a lost response. Changing launch options with that ID fails. A retry keeps its original instance even if an image name or instance name has since been reused. See [creation retries](images.md#creation-retries) for removed-instance behavior and the controller schema upgrade.

## Run a registry image

With the daemon and guest bundle configured, run a public image directly:

```sh
./target/debug/cell --socket /var/tmp/cell-oci/api.sock run --name alpine-hello alpine:3.22 -- /bin/echo hello
./target/debug/cell --socket /var/tmp/cell-oci/api.sock rm alpine-hello
```

`run` acquires a missing image on the selected daemon and prepares its filesystem in a builder VM. Repeated runs use the cache without registry access. Use `cell pull IMAGE` to prepare ahead of time or refresh a tag, and `cell run --pull never IMAGE` to forbid new registry acquisition.

The CLI prints the run request UUID on stderr. Use `cell inspect --request UUID` to inspect a waiting request and `cell cancel UUID` to prevent it from creating an instance. Repeating the original command with its `--request-id` preserves the selected image across daemon restart and tag changes. See [registry support](registry.md) for source selection, retry, cancellation, and transport behavior.

## Publish a web server

With the development daemon configured as above:

```sh
./target/debug/cell --socket /var/tmp/cell-oci/api.sock run -d --name web -p 8080:80 nginx:alpine
curl http://127.0.0.1:8080/
./target/debug/cell --socket /var/tmp/cell-oci/api.sock ps
./target/debug/cell --socket /var/tmp/cell-oci/api.sock logs web
./target/debug/cell --socket /var/tmp/cell-oci/api.sock stop web
./target/debug/cell --socket /var/tmp/cell-oci/api.sock rm web
```

The application may take a moment to start accepting connections. Publication defaults to host loopback; external exposure requires an explicit address such as `-p 0.0.0.0:8080:80`. TCP forwarding uses vsock and works with either egress policy. See [networking](networking.md) for prerequisites, limits, lifecycle behavior, guest-bundle upgrades, and verification.

## Verify guest internet and network recovery

After building the host and current guest bundle, run the public smoke in a fresh report directory:

```sh
nix develop
uv run --no-project scripts/smoke_egress.py --report-dir /tmp/cell-internet-evidence
```

The test cold-runs a pinned public Python image, verifies public DNS, HTTP, and HTTPS certificate checks inside the VM, restarts the daemon, and proves isolated execution with the same cached image. It creates a disposable node with a slirp4netns internet uplink. Host interfaces, routes, and resolver configuration remain outside that namespace.

To test DNS fallback and overload without internet access, build the local DNS application fixture and run:

```sh
uv run --no-project scripts/build_oci_fixture.py --mode dns --output fixtures/oci/dns
uv run --no-project scripts/test_egress_dns.py --report-dir /tmp/cell-dns-evidence
```

The fixture runs inside real microVMs and uses a bounded local upstream. It exercises truncated UDP answers and TCP retry, caching, query saturation, stalled TCP clients, exec and stop under load, and complete resolver termination after supervisor or resolver loss.

Run interruption and ownership tests with the explicit fault build:

```sh
cargo build -p cell-cli --locked --features fault-injection --target-dir target/faults
uv run --no-project scripts/test_egress_faults.py --report-dir /tmp/cell-network-fault-evidence
```

These diagnostic tests cover network setup, interrupted cleanup, cancellation, request retries, and foreign-resource collisions. See [networking](networking.md) and [recorded results](../verification/networking.md) for the lifecycle contract and remaining qualification.

To verify connection, packet, and bandwidth budgets together with shared application and builder admission:

```sh
uv run --no-project scripts/build_oci_fixture.py --mode network --output fixtures/oci/network
uv run --no-project scripts/test_network_limits.py --report-dir /tmp/cell-network-limit-evidence
cargo build -p cell --example network_lease --locked
uv run --no-project scripts/test_network_slots.py --report-dir /tmp/cell-network-slot-evidence
```

Use the fault build from the preceding commands. The first suite drives real VM traffic and checks admission through a controlled memory view inside a private mount namespace. The second verifies source-subnet pinning, scoped NAT cleanup, and safe collection after owner loss. Public networking currently adds a conservative 768 MiB host reservation per instance; see [the budget contract](networking.md#network-budgets-and-admission).

## Verify image preparation

Run the public workflow and filesystem conversion suites with fresh report directories:

```sh
uv run --no-project scripts/build_fixture.py
uv run --no-project scripts/test_images.py --diagnostic-unjailed --report-dir /tmp/cell-images-evidence
uv run --no-project scripts/test_builder.py --diagnostic-unjailed --report-dir /tmp/cell-builder-evidence
```

The tests cover public import and run, canonical cache reuse across archive encodings, overrides, ownership, links, layer deletions, private writes, and cleanup. A corrupted layer cannot publish a prepared image or bypass validation through a cache hit. The host never mounts the converted filesystem.

Check malformed transport archives, image metadata, layer validation, and preparation storage limits:

```sh
uv run --no-project scripts/test_image_inputs.py --diagnostic-unjailed --report-dir /tmp/cell-image-input-evidence
```

The suite first converts a valid control, then requires each invalid input to fail without publishing an application disk or creating an application instance. It verifies builder cleanup and an unrelated host sentinel after each case. Verified source archives may remain in the cache until final collection. Compressed fixtures exercise the expanded-stream limit and a full builder work disk. The CLI includes the bounded external-tool cause, such as `no space left on device`.

Verify creation retries across daemon restart, image eviction, concurrent clients, and name reuse:

```sh
uv run --no-project scripts/build_oci_fixture.py --mode nonroot --output fixtures/oci/nonroot
uv run --no-project scripts/test_run_retries.py --diagnostic-unjailed --report-dir /tmp/cell-run-retry-evidence
```

This suite also starts with a schema-1 controller fixture, checks its upgrade, and preserves the original failed and removed creation requests. It imports different images under the same local name to verify that only a new request selects the replacement image.

Verify users, working directories, exec inheritance, and custom stop signals with additional OCI fixtures:

```sh
uv run --no-project scripts/build_oci_fixture.py --mode nonroot --output fixtures/oci/nonroot
uv run --no-project scripts/build_oci_fixture.py --mode identity --output fixtures/oci/identity
uv run --no-project scripts/build_oci_fixture.py --mode shellless --output fixtures/oci/shellless
uv run --no-project scripts/test_process_settings.py --diagnostic-unjailed --report-dir /tmp/cell-process-evidence
```

The tests run numeric and named users, follow image-local account symlinks, verify supplementary groups, and execute a static application whose image has no shell or Cell management files. The current guest protocol and prepared metadata are version 2. Rebuild the guest bundle and development fixture after upgrading from version 1.

Trusted builder bundles use the [current bundle schema](versions.md) with a version-2 builder control protocol, forwarding, egress, volume-mount, and readiness capabilities 1, and an explicit materialization recipe. Rebuild older bundles with `scripts/build_builder.py` before using registry image support or named volumes.

Build the explicit checkpoint-enabled executable to verify recovery and controller responsiveness:

```sh
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_image_faults.py --diagnostic-unjailed --report-dir /tmp/cell-image-fault-evidence
```

The test requires both `hello` and `nonroot` OCI fixtures from the commands above. It pauses preparation at durable boundaries, restarts the daemon, kills a preparation owner, and checks stop behavior before application launch. It also tests source corruption with a cached image and owner loss after canonical cache commit. The normal build has no checkpoint controls. See [phase-two evidence](../verification/phase-2.md) for recorded results.

Check stopped VMs across daemon loss and the real builder deadline:

```sh
uv run --no-project scripts/test_supervisor_session.py --diagnostic-unjailed --report-dir /tmp/cell-session-evidence
uv run --no-project scripts/test_builder_timeout.py --diagnostic-unjailed --report-dir /tmp/cell-builder-timeout-evidence
```

The timeout test uses the fault executable above and leaves the production 180-second deadline unchanged. It freezes Firecracker after source resolution, restarts the daemon, and checks termination, cleanup, request deduplication, and successful conversion with a fresh request. Allow about three minutes. Diagnostic supervisors create independent sessions before spawning VMs, so daemon loss cannot send a job-control hangup to a stopped VM's supervisor.

Check application-layer links with a separately built, instrumented builder:

```sh
uv run --no-project scripts/build_builder.py --unpacker-wrapper guest/umoci-check --output fixtures/builder-links
uv run --no-project scripts/test_layer_links.py --diagnostic-unjailed --report-dir /tmp/cell-layer-link-evidence
```

This trusted development wrapper measures writable staging sentinels, source metadata, input, and runtime files around the pinned umoci invocation. It checks content, inode identity, link counts, ownership, permissions, size, and modification time outside the image root. The dedicated bundle stays in `fixtures/builder-links`; ordinary builds use the unwrapped unpacker. No application layers are extracted on the host. See [timeout and confinement results](../verification/phase-2.md#supervisor-sessions-builder-timeout-and-layer-confinement).

## Verify real image compatibility

To rerun the original lifecycle suites against a freshly converted OCI image,
use an extracted [native package](packaging.md) as the normal CLI and guest
bundle, then build the explicit fault CLI with the host Rust toolchain:

```sh
cargo build -p cell-cli --features fault-injection --locked
nix develop --command uv run --no-project scripts/test_image_lifecycle.py \
	--cell /path/to/extracted-node/bin/cell --fault-cell target/debug/cell \
	--assets /path/to/extracted-node/share/cell/guests/builder.json \
	--diagnostic-unjailed --report-dir /path/to/new-lifecycle-report
cargo build -p cell-cli --locked
```

The driver builds the long-running OCI fixture, imports it through the public
CLI, verifies the converted artifacts, and runs the guest, CLI, and worker
fault suites against those bytes. It explicitly requests the fixture's
`/ready` probe. OCI images do not acquire a default probe from these tests.
See [converted-image lifecycle verification](../verification/converted-lifecycle.md).

Build the pinned Alpine, Debian slim, and non-root distroless fixtures, then run their applications through the public CLI:

```sh
nix develop
cargo build -p cell-registry --example fetch --locked
cargo build -p cell-cli --locked
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_compat_fixtures.py --fetch
uv run --no-project scripts/test_compatibility.py --diagnostic-unjailed --report-dir /tmp/cell-compatibility-evidence
uv run --no-project scripts/test_compat_fixtures.py --report-dir /tmp/cell-compat-fixture-evidence
```

Only the initial acquisition needs registry access. Later fixture builds omit `--fetch` and verify cached source blobs. [compatibility.json](../compatibility.json) pins each base and selected Linux amd64 manifest. Debian and distroless receive a repository-owned dynamically linked application probe; their base layers remain opaque on the host. Fixture receipts record the probe source, compiler, ELF interpreter, library requirements, and derived manifest. Changed inputs require a new `--output` directory.

The VM suite checks actual musl and glibc execution, non-root identity, filesystem metadata, shellless exec, graceful stop, daemon restart, private writes, immutable cached images, and collection. Reports include artifact identities and sizes, guest bundle versions, cache usage, and cold import and warm launch timings. The fixture suite checks repeated offline builds, interrupted receipt publication, and rejection of changed inputs. See [image compatibility](images.md#verified-compatibility) and [recorded results](../verification/phase-2.md#real-image-compatibility-and-filesystem-metadata).

## Verify automatic image acquisition

The automatic creation suite uses a deterministic registry and real KVM. Build the checkpoint executable for the fault variant as shown above.

```sh
uv run --no-project scripts/test_auto_runs.py --diagnostic-unjailed --report-dir /tmp/cell-auto-run-evidence
uv run --no-project scripts/test_auto_runs.py --cell target/faults/debug/cell --faults --diagnostic-unjailed --report-dir /tmp/cell-auto-run-fault-evidence
```

The checks cover cold execution, offline cache reuse, cancellation, reserved names, committed source identities, lost responses, and recovery after daemon loss and interrupted collection. A separate public smoke uses `scripts/smoke_run.py --reference REGISTRY/IMAGE@sha256:DIGEST` with `--diagnostic-unjailed` and a fresh `--report-dir`. See [recorded image evidence](../verification/phase-2.md) for a tested digest and results.

The driver also holds two uncached runs at the registry concurrently, then
checks shared preparation, distinct instances, output, and retry identity.
It records node process identities and refuses success if cleanup leaves a
recorded process alive. See [concurrent-image verification](../verification/image-concurrency-refresh.md).

## Verify lifecycle endurance

The [endurance driver](../verification/endurance.md) uses a native package and an
existing OCI layout to check repeated real microVM creation, guest exec, stop,
and removal. It checks runtime cleanup after every batch and records retained
removal metadata separately. Run a pilot with `--cycles 16` before the full
1,000-cycle release check.

```sh
uv run python scripts/test_endurance.py --archive /path/to/cell-linux-amd64.tar.gz --cycles 1000 --concurrency 16 --diagnostic-unjailed --report-dir /var/tmp/cell-endurance-evidence
```

## Verify cold restoration

With the node controller stopped, `cell recovery inspect --state-dir /path/to/state`
reports live or uncertain execution and preserves the startup fence. See
[offline inventory verification](../verification/recovery-inventory.md) for the
qualified package and exit statuses.

The [cold backup contract](backup.md) covers complete stopped-node snapshots,
worker inventory, and the durable startup fence used during restoration. The
[regression exercise](../verification/cold-restore.md) creates a temporary native
node and verifies restoration of private instance and named-volume data.

```sh
uv run python scripts/test_cold_restore.py --archive /path/to/cell-linux-amd64.tar.gz --inventory --diagnostic-unjailed --report-dir /var/tmp/cell-cold-restore-evidence
```

Use a native package that supports controller schema 24 or later.

Controller schema 25 also retains accepted transactions independently in
`controller.db.authority`. Startup can reconstruct a stale or missing controller
database before reconciling surviving workers. Preserve the journal and worker
state during controller-only recovery. See [the backup contract](backup.md) and
[recovery verification](../verification/recovery-authority.md) for the supported
scope. The real-VM regression is:

```sh
uv run python scripts/test_controller_authority.py --archive /path/to/cell-linux-amd64.tar.gz --diagnostic-unjailed --report-dir /var/tmp/cell-authority-evidence
```

## Manage the image cache

The daemon defaults to an 8 GiB cache limit. Set `daemon --cache-limit-mib MIB` to change it. The setting persists across restarts. Query usage and collect unused files through the selected daemon:

```sh
cell image usage --json
cell image prune
cell image prune --all
```

Normal pruning retains named images. `--all` also removes unused names. Both protect retained instances, live uploads, and ongoing preparations. Instance removal preserves its reusable image until explicit pruning. See the [cache contract](images.md#cache-limits-and-collection) for accounting, recovery, and API details.

Verify upload admission, concurrent writers, collection recovery, and quota exhaustion after a real conversion:

```sh
uv run --no-project scripts/test_cache.py --report-dir /tmp/cell-cache-evidence
uv run --no-project scripts/test_cache_faults.py --report-dir /tmp/cell-cache-fault-evidence
uv run --no-project scripts/test_cache_image_limits.py --diagnostic-unjailed --report-dir /tmp/cell-cache-image-evidence
```

The first two scripts exercise the Unix API without starting VMs. The fault script uses `target/faults/debug/cell` from the checkpoint-enabled build above. The last script uses real KVM and the builder bundle. The public image workflow also verifies collection while an application runs, after stop, after removal, and after reimport.

## Run development checks

```sh
nix develop
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo build -p cell-cli --locked
```

The final build restores the normal executable after tests enable all features, including fault injection.

CLI tests cover diagnostic failures. Real KVM and jailed smoke results are separate evidence; passing Rust tests does not establish VM isolation.
