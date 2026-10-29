# Run inside `nix develop` (or direnv); Rust and uv come from the host.

python := "uv run --no-project --no-managed-python"
ruff := "uv tool run ruff==0.17.0"

# List available development commands.
default:
    @just --list

# Format workspace Rust and project Python sources.
format:
    cargo fmt --all
    {{ ruff }} format --no-cache scripts cell-oci-spec/tools

# Check formatting without changing files.
format-check:
    cargo fmt --all -- --check
    {{ ruff }} format --no-cache --check scripts cell-oci-spec/tools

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

    {{ python }} scripts/dev.py --tier fast
    cargo clippy "${scope[@]}" --all-targets "${features[@]}" --locked "${fixes[@]}" -- "${lint_flags[@]}"

# Type-check every workspace target and feature without building executables.
check:
    cargo check --workspace --all-targets --all-features --locked

# Build workspace binaries with normal features; accepts Cargo options.
[positional-arguments]
build *args:
    cargo build --workspace --locked "$@"

# Run workspace tests and doctests; accepts a filter and Cargo test options.
[positional-arguments]
test *args:
    cargo test --workspace --all-features --locked "$@"

# Exercise standalone peer protocols over real TCP without KVM or a controller.
test-p2p:
    cargo test --package cell-p2p --locked

# Check enrollment authority, peer-key possession, renewal, and explicit replacement.
test-peer-bindings:
    cargo test --package cell --all-features --locked cluster::peers::tests

# Enroll, bind, renew, and revoke a node over selected libp2p with no TCP listener.
test-p2p-control: test-peer-bindings
    cargo test --package cell --all-features --locked cluster::p2p::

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

# Run the complete source checks, including Python tests; no VM setup required.
verify:
    {{ python }} scripts/dev.py --tier source

# Build trusted OCI and application runtimes with filesystem-template initialization.
[positional-arguments]
build-template-fixture output:
    {{ python }} scripts/build_builder.py --output "$1"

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
    cargo build --locked --release --target x86_64-unknown-linux-musl --package cell-agent --example workspace-sftp-probe --jobs 4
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

# Check the outbound-only topology, enrolled workers, real guests, and cleanup.
[positional-arguments]
test-outbound *args:
    {{ python }} scripts/test_outbound_network.py "$@"

# Exercise private PostgreSQL, attachments, and recovery with worker ingress blocked.
[positional-arguments]
test-outbound-private *args:
    {{ python }} scripts/test_private_workers.py --outbound "$@"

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

# Check named-volume ownership, retention, management copy, and cleanup.
[positional-arguments]
test-volumes *args:
    {{ python }} scripts/test_volumes.py "$@"

# Qualify durable grouped jobs through two outbound-only workers and real VMs.
[positional-arguments]
test-job-groups *args:
    {{ python }} scripts/test_job_groups.py "$@"

# Build and qualify groups, fault cleanup, and affected local regressions.
[positional-arguments]
qualify-job-groups report_dir postgres_layout:
    {{ python }} scripts/qualify_job_groups.py --report-dir "$1" --postgres-layout "$2"

# Build matching dev assets and run the complete outbound and local regression suite.
[positional-arguments]
qualify-outbound report_dir postgres_layout:
    {{ python }} scripts/qualify_outbound.py --report-dir "$1" --postgres-layout "$2"

# Rerun the transport comparison with an explicitly selected archived probe binary.
[positional-arguments]
compare-outbound *args:
    {{ python }} scripts/compare_outbound_transports.py "$@"
