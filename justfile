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

# Run the cell CLI; accepts CLI arguments, such as --help or doctor.
[positional-arguments]
run *args:
    cargo run --package cell-cli --locked -- "$@"

# Run the complete source checks, including Python tests; no VM setup required.
verify:
    {{ python }} scripts/dev.py --tier source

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

# Qualify accepted worker intent with a local probe and real VMs.
[positional-arguments]
test-worker-intent *args:
    {{ python }} scripts/test_worker_intent.py "$@"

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
