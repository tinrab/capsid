# Run inside `nix develop` (or direnv); Rust and uv come from the host.

python := "uv run --no-project"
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

# Check formatting, metadata, Python lint, and every Rust target and feature.
lint:
    {{ python }} scripts/dev.py --tier fast
    cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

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

# Build matching dev assets and run the complete outbound and local regression suite.
[positional-arguments]
qualify-outbound report_dir postgres_layout:
    {{ python }} scripts/qualify_outbound.py --report-dir "$1" --postgres-layout "$2"

# Rerun the transport comparison with an explicitly selected archived probe binary.
[positional-arguments]
compare-outbound *args:
    {{ python }} scripts/compare_outbound_transports.py "$@"
