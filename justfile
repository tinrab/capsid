# Run inside `nix develop` (or direnv); Rust and uv come from the host.

python := "uv run --no-project --no-managed-python"
ruff := "uv tool run ruff==0.17.0"

# List available development commands.
default:
    @just --list

# Format workspace Rust and project Python sources.
format:
    cargo fmt --all
    oxfmt .
    {{ ruff }} format --no-cache scripts examples sdk cell-oci-spec/tools

# Check formatting without changing files.
format-check:
    cargo fmt --all -- --check
    {{ ruff }} format --no-cache --check scripts examples sdk cell-oci-spec/tools

# Check style and Clippy; defaults to every workspace target and feature.
[arg("features", long="features")]
[arg("fix", long="fix", value="true")]
[arg("package", long="package")]
[positional-arguments]
lint fix="false" package="" features="all":
    #!/usr/bin/env bash
    set -euo pipefail

    case "$1" in
        true) fixes=(--fix --allow-dirty) ;;
        false) fixes=() ;;
        *) echo "fix must be true or false" >&2; exit 1 ;;
    esac

    scope=(--workspace)
    if [[ -n "$2" ]]; then
        scope=(--package "$2")
    fi

    # An empty feature selection uses the package's default features.
    features=()
    if [[ "$3" == "all" ]]; then
        features=(--all-features)
    elif [[ -n "$3" ]]; then
        features=(--features "$3")
    fi

    disallow=(
        warnings
        deprecated
        unused_extern_crates
        unused_import_braces
        unused_qualifications
        clippy::clone_on_ref_ptr
        clippy::all
        clippy::correctness
        clippy::suspicious
        clippy::complexity
        clippy::perf
        clippy::style
    )
    lint_flags=()
    for lint in "${disallow[@]}"; do
        lint_flags+=(-D "$lint")
    done

    {{ python }} scripts/dev.py
    cargo clippy "${scope[@]}" --all-targets "${features[@]}" --locked "${fixes[@]}" -- "${lint_flags[@]}"

# Type-check every workspace target and feature without building executables.
check:
    cargo check --workspace --all-targets --all-features --locked

# Build workspace binaries with normal features; accepts Cargo options.
[positional-arguments]
build *args:
    cargo build --workspace --locked "$@"

# The single source check: workspace tests and doctests, then host-only Python tests.
# A filter or Cargo test options run only the matching Rust tests.
[positional-arguments]
test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo test --workspace --all-features --locked "$@"
    if [ $# -eq 0 ]; then
        for name in scratch acceptance_process installer_bootstrap qualification_resume ledger_client sdk; do
            {{ python }} "scripts/test_$name.py"
        done
    fi

# Exchange standalone application data directly and through a firewall-isolated relay.
[positional-arguments]
test-p2p-network *args:
    {{ python }} scripts/test_p2p.py "$@"

# Build trusted guest inputs before starting the Cell peer networking workflow.
build-p2p-fixtures:
    {{ python }} scripts/build_builder.py
    {{ python }} scripts/build_fixture.py

# Deploy an enrolled worker service over direct or relayed peer connections.
[positional-arguments]
test-p2p-cell *args:
    {{ python }} scripts/test_p2p_cell.py "$@"

# Run the cell CLI; accepts CLI arguments, such as --help or doctor.
[positional-arguments]
run *args:
    cargo run --package cell-cli --locked -- "$@"

# Build trusted OCI and application runtimes with filesystem-template initialization.
[positional-arguments]
build-template-fixture output:
    {{ python }} scripts/build_builder.py --output "$1"

# Pull the pinned Python image through a disposable daemon and keep its prepared disks.
[positional-arguments]
build-python-fixture output *args:
    {{ python }} scripts/build_python_fixture.py --output "$@"

# Time cold, template, and pool starts of a prepared image.
[positional-arguments]
bench-start *args:
    {{ python }} scripts/bench_start.py "$@"

# Push code bundles into runs and read the results they post.
[positional-arguments]
test-run-io *args:
    {{ python }} scripts/test_run_io.py "$@"

# Call Python functions in real sandboxes through the SDK; --packages builds a pip template and needs root.
[positional-arguments]
test-functions *args:
    {{ python }} scripts/test_functions.py "$@"

# Drive long-lived sandboxes from the Python SDK: commands, files, background processes, lifetimes, and forks.
[positional-arguments]
test-sandboxes *args:
    {{ python }} scripts/test_sandboxes.py "$@"

# Serve web endpoints from the Python SDK: replicas, app.run() cleanup, app.deploy(), lookup, and redeploys.
[positional-arguments]
test-web *args:
    {{ python }} scripts/test_web.py "$@"

# Run scheduled jobs from the Python SDK: repeated slots, skipped overlaps, retry now, and redeploys.
[positional-arguments]
test-schedules *args:
    {{ python }} scripts/test_schedules.py "$@"

# Restore boot snapshots instead of booting: captures, clones, identity, and a damaged snapshot.
[positional-arguments]
test-snapshots *args:
    {{ python }} scripts/test_snapshots.py "$@"

# Exercise sealed Python environments and independent local filesystem clones.
[positional-arguments]
test-templates *args:
    {{ python }} scripts/test_templates.py "$@"

# Execute queued finite jobs from a saved local template with two application guests.
[positional-arguments]
test-template-jobs *args:
    {{ python }} scripts/test_template_jobs.py "$@"

# Exercise prepared service replicas, queue retirement, updates, and rollback locally.
[positional-arguments]
test-template-services *args:
    {{ python }} scripts/test_template_services.py "$@"

# Exercise queue-only zero activation and final-worker retirement on the local host.
[positional-arguments]
test-queue-scale-zero *args:
    {{ python }} scripts/test_queue_scale_zero.py "$@"

# Wake and drain a local prepared HTTP API with bounded request admission.
[positional-arguments]
test-http-activation *args:
    {{ python }} scripts/test_http_activation.py "$@"

# Exercise local warm Python sandboxes, exclusive leases, expiry, and cleanup.
[positional-arguments]
test-warm-sandbox-pools *args:
    {{ python }} scripts/test_warm_sandbox_pools.py "$@"

# Exercise ordinary finite jobs, including the focused controller-recovery case.
[positional-arguments]
test-jobs *args:
    {{ python }} scripts/test_jobs.py "$@"

# Exercise service updates, pinned rollback, drain, and exclusive volumes.
[positional-arguments]
test-updates *args:
    {{ python }} scripts/test_updates.py "$@"

# Lose the leader of three controllers during dispatch, rollout, and cleanup; needs a fault-injection build.
[positional-arguments]
test-ha *args:
    {{ python }} scripts/test_ha.py "$@"

# Build the guest protocol examples as an OCI layout archive with Docker buildx.
build-ledger-image output:
    docker buildx build --build-context sdk=sdk/python --output type=oci,dest={{ output }} examples/ledgers

# Build the headless-browser crawler example as an OCI layout archive with Docker buildx.
build-crawler-image output:
    docker buildx build --build-context sdk=sdk/python --output type=oci,dest={{ output }} examples/crawler

# Run the crawler swarm on real websites in a disposable network namespace.
[positional-arguments]
test-crawler-swarm *args:
    {{ python }} scripts/test_crawler_swarm.py "$@"

# Run the guest protocol examples in real VMs; add --enrolled to use an enrolled worker.
[positional-arguments]
test-guest-protocol *args:
    {{ python }} scripts/test_guest_protocol.py "$@"

# Build the root-capable test VM (NixOS with nested KVM, Docker, and gVisor).
vm-build:
    nix build .#nixosConfigurations.cell-test.config.system.build.vm -o .artifacts/vm/result

# Drive the test VM: up, down, ssh [-- command], or run <recipe> [args] as root in /work.
[positional-arguments]
vm *args:
    {{ python }} scripts/vm.py "$@"

# Run hostile code under gVisor and check the host stays out of reach; --isolation standard documents runc.
[positional-arguments]
test-gvisor *args:
    {{ python }} scripts/test_gvisor.py "$@"

# Run instances as Docker containers through the CLI and a Docker-enabled daemon.
[positional-arguments]
test-docker *args:
    {{ python }} scripts/test_docker.py "$@"

# Pull from a registry that requires a login, with the password in a managed secret.
[positional-arguments]
test-registry-login *args:
    {{ python }} scripts/test_registry_login.py "$@"

# Build trusted guest assets with the current checkpoint-capable agent.
[positional-arguments]
build-checkpoint-fixture output:
    {{ python }} scripts/build_fixture.py --output "$1"

# Inspect shared-filesystem support inside the pinned real-KVM guest.
[positional-arguments]
probe-workspace-kernel *args:
    {{ python }} scripts/probe_workspace_backend.py "$@"

# Build trusted assets for the shared-workspace backend experiment.
[positional-arguments]
build-workspace-fixture output *args:
    cargo build --locked --release --target x86_64-unknown-linux-musl --package cell-agent --jobs 4
    cargo build --locked --release --target x86_64-unknown-linux-musl --package cell-workspace --example workspace-sftp-probe --jobs 4
    cargo build --locked --release --target x86_64-unknown-linux-musl --package cell-workspace --jobs 4
    {{ python }} scripts/build_workspace_fixture.py --output "$@"

# Exercise live sharing and server grants using three local diagnostic VMs.
[positional-arguments]
test-workspace-backend *args:
    {{ python }} scripts/test_workspace_backend.py "$@"

# Check accepted workspace intent and quota-volume provisioning with real KVM.
[positional-arguments]
test-workspace-catalogue *args:
    {{ python }} scripts/test_workspace_catalogue.py "$@"

# Qualify the guest storage service, quotas, fencing, and restart recovery.
[positional-arguments]
test-workspace-service *args:
    {{ python }} scripts/test_workspace_service.py "$@"

# Check CLI-driven storage creation, controller recovery, and explicit deletion.
[positional-arguments]
test-workspace-control *args:
    {{ python }} scripts/test_workspace_control.py "$@"

# Check controller grant admission, fencing, and client execution renewal in real VMs.
[positional-arguments]
test-workspace-grants *args:
    {{ python }} scripts/test_workspace_grants.py "$@"

# Check init-owned dynamic mounts in three real VMs with fixed fixture routes.
[positional-arguments]
test-workspace-mounts *args:
    {{ python }} scripts/test_workspace_mounts.py "$@"

# Qualify CLI-owned mounts and data routes with three real local VMs.
[positional-arguments]
test-workspace-workflow *args:
    {{ python }} scripts/test_workspace_workflow.py "$@"

# Qualify local and two-worker networking, faults, egress, SSH, and ingress.
[positional-arguments]
test-network archive report_dir:
    {{ python }} scripts/qualify_private_network.py --regression-archive "$1" --report-dir "$2"

# Exercise the host proxy, committed accounting reply loss, and retained cleanup without VMs.
[positional-arguments]
test-egress-proxy *args:
    cargo build --locked --package cell --example egress_proxy --jobs 4
    {{ python }} scripts/test_egress_proxy.py "$@"

# Exercise restricted networking and broker lifecycles; preparation faults need a fault-injection build.
[positional-arguments]
test-restricted-network *args:
    {{ python }} scripts/test_restricted_network.py "$@"

# Qualify accepted worker intent with a local probe and real VMs.
[positional-arguments]
test-worker-intent *args:
    {{ python }} scripts/test_worker_intent.py "$@"

# Exercise local connection autoscaling with two small guests; --faults needs a fault-injection build.
[positional-arguments]
test-autoscale *args:
    {{ python }} scripts/test_autoscale.py "$@"

# Exercise authoritative queue demand and idle retirement with two small local guests.
[positional-arguments]
test-queue-autoscale *args:
    {{ python }} scripts/test_queue_autoscale.py "$@"

# Check local CLI lifecycle, execution receipts, and recovery with real VMs.
[positional-arguments]
test-cli *args:
    {{ python }} scripts/test_cli.py "$@"

# Isolate two projects over the TLS network API: names, roles, tokens, quotas, policies, and activity.
[positional-arguments]
test-projects *args:
    {{ python }} scripts/test_projects.py "$@"

# Check named-volume ownership, retention, management copy, and cleanup.
[positional-arguments]
test-volumes *args:
    {{ python }} scripts/test_volumes.py "$@"

# Drain a worker and move services, sandboxes, and volumes to another.
[positional-arguments]
test-node-drain *args:
    {{ python }} scripts/test_node_drain.py --cell target/debug/cell --assets fixtures/builder/builder.json --layout fixtures/oci/hello --diagnostic-unjailed "$@"

# Forget a lost worker and bring its sandbox, service, and job back on another.
[positional-arguments]
test-worker-loss *args:
    {{ python }} scripts/test_worker_loss.py "$@"

# Qualify durable grouped jobs through two control-only workers and real VMs.
[positional-arguments]
test-job-groups *args:
    {{ python }} scripts/test_job_groups.py "$@"

# Build and qualify groups, fault cleanup, and affected local regressions.
[positional-arguments]
qualify-job-groups report_dir postgres_layout:
    {{ python }} scripts/qualify_job_groups.py --report-dir "$1" --postgres-layout "$2"
