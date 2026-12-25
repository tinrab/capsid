# Run inside `nix develop` (or direnv); Rust and uv come from the host.

python := "uv run --no-project --no-managed-python"

# List available development commands.
default:
    @just --list

# Format Rust with rustfmt, Markdown and JSON with oxfmt, and Python with Ruff.
format:
    {{ python }} scripts/dev.py format

# Check formatting without changing files.
format-check:
    {{ python }} scripts/dev.py format-check

# Check style, no-slop, the API schema, the TypeScript workspace when pnpm is on the path, and Clippy; defaults to every workspace target and feature.
[arg("features", long="features")]
[arg("fix", long="fix", value="true")]
[arg("package", long="package")]
[positional-arguments]
lint fix="false" package="" features="all":
    #!/usr/bin/env bash
    set -euo pipefail

    case "$1" in
        true) fixes=(--fix --allow-dirty) no_slop=(--fix) ;;
        false) fixes=() no_slop=() ;;
        *) echo "fix must be true or false" >&2; exit 1 ;;
    esac

    scope=(--workspace)
    if [[ -n "$2" ]]; then
        scope=(--package "$2")
        no_slop+=(--package "$2")
    fi

    # An empty feature selection uses the package's default features.
    features=()
    if [[ "$3" == "all" ]]; then
        features=(--all-features)
    elif [[ -n "$3" ]]; then
        features=(--features "$3")
    fi

    {{ python }} scripts/dev.py
    cargo xtask no-slop "${no_slop[@]}"
    cargo xtask api-schema --check
    if command -v pnpm >/dev/null; then
        node sdk/typescript/sdk/scripts/generate.ts --check
        pnpm --silent turbo run lint typecheck format:check --output-logs=errors-only
    fi
    cargo clippy "${scope[@]}" --all-targets "${features[@]}" --locked "${fixes[@]}" -- -D warnings

# Write the command reference in www/docs from the commands' help; the workspace tests fail while it differs.
docs-cli:
    CAPSID_WRITE_DOCS=1 cargo test --package capsid --bin capsid --locked cli::tests::reference

# Type-check every workspace target and feature without building executables.
check:
    cargo check --workspace --all-targets --all-features --locked

# Build workspace binaries with normal features; accepts Cargo options.
[positional-arguments]
build *args:
    cargo build --workspace --locked "$@"

# Build the TypeScript packages and publish them to npm under @capsidjs; needs `npm login` with rights to the scope.
[positional-arguments]
publish-npm *args:
    pnpm install --frozen-lockfile
    pnpm --filter "./sdk/typescript/*" build
    pnpm --filter "./sdk/typescript/*" publish --access public "$@"

# Run workspace tests and doctests, then the Python tests that need no VM, then
# the TypeScript packages' tests when pnpm is on the path.
# A filter or Cargo test options run only the matching Rust tests.
[positional-arguments]
test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo test --workspace --all-features --locked "$@"
    if [ $# -eq 0 ]; then
        for name in scratch acceptance_process ledger_client replica history bucket_client sdk; do
            {{ python }} "scripts/test_$name.py"
        done
        if command -v pnpm >/dev/null; then
            pnpm --silent turbo run test --output-logs=errors-only
        fi
    fi

# Exchange standalone application data directly and through a firewall-isolated relay.
[positional-arguments]
test-p2p-network *args:
    {{ python }} scripts/test_p2p.py "$@"

# Build every fixture the acceptance suites read; a fixture rebuilds when its inputs change.
[positional-arguments]
fixtures *args:
    {{ python }} scripts/build_fixtures.py "$@"

# Build, refresh fixtures, then run every acceptance suite; --root runs the root suites (in the test VM).
[positional-arguments]
test-all report_dir *args:
    {{ python }} scripts/test_all.py --report-dir "$@"

# Deploy an enrolled worker service over direct or relayed peer connections.
[positional-arguments]
test-p2p-capsid *args:
    {{ python }} scripts/test_p2p_capsid.py "$@"

# Run the capsid CLI; accepts CLI arguments, such as --help or doctor.
[positional-arguments]
run *args:
    cargo run --package capsid --locked -- "$@"

# Push code bundles into runs and read the results they post.
[positional-arguments]
test-run-io *args:
    {{ python }} scripts/test_run_io.py "$@"

# Call Python functions in real sandboxes through the SDK; --packages commits an image with pip packages and needs root.
[positional-arguments]
test-functions *args:
    {{ python }} scripts/test_functions.py "$@"

# Drive long-lived sandboxes from the Python SDK: commands, files, background processes, lifetimes, and forks.
[positional-arguments]
test-sandboxes *args:
    {{ python }} scripts/test_sandboxes.py "$@"

# Drive sandboxes, files, sessions, forks, functions, and objects from the TypeScript SDK; needs node.
[positional-arguments]
test-typescript-sdk *args:
    {{ python }} scripts/test_typescript_sdk.py "$@"

# Serve web endpoints from the Python SDK: replicas, app.run() cleanup, app.deploy(), lookup, and redeploys.
[positional-arguments]
test-web *args:
    {{ python }} scripts/test_web.py "$@"

# Run scheduled jobs from the Python SDK: repeated slots, skipped overlaps, retry now, and redeploys.
[positional-arguments]
test-schedules *args:
    {{ python }} scripts/test_schedules.py "$@"

# Start a function's sandboxes from a snapshot of the first one after its setup.
[positional-arguments]
test-function-snapshots *args:
    {{ python }} scripts/test_function_snapshots.py "$@"

# Send logs to an OTLP address, and read those of a function and of its calls.
[positional-arguments]
test-logs *args:
    {{ python }} scripts/test_logs.py "$@"

# Restore boot snapshots instead of booting: captures, clones, identity, and a damaged snapshot.
[positional-arguments]
test-snapshots *args:
    {{ python }} scripts/test_snapshots.py "$@"

# Drive a ledger on workers as the operator: batches, binary entries, reads and follows, `tail`, `expect_next`, retries by request ID, claims and epochs, snapshots and trims, and removal.
[positional-arguments]
test-ledgers *args:
    {{ python }} scripts/test_ledgers.py "$@"

# Reach durable sandboxes by class and key: per-key state on volumes and in SQLite storage, idle stops and checkpoints, alarms, class updates, and removal; `--cluster` loses the worker of a key.
[positional-arguments]
test-durables *args:
    {{ python }} scripts/test_durables.py "$@"

# Put idle sandboxes to sleep and wake them with exec, start, capsid fs, and a port forward.
[positional-arguments]
test-sleep *args:
    {{ python }} scripts/test_sleep.py "$@"

# Lose the hosts of running sandboxes that are saved every minute: killed, cut off for good and for seconds, and with a daemon that dies in a save; a service and a dev box are saved as well.
[positional-arguments]
test-standby *args:
    {{ python }} scripts/test_standby.py "$@"

# Wake a sleeping service or sandbox with requests at the edge, on a published port, and in a private network.
[positional-arguments]
test-wake *args:
    {{ python }} scripts/test_wake.py "$@"

# Run Python function calls whose steps, sleeps, and messages survive a daemon restart.
[positional-arguments]
test-durable-execution *args:
    {{ python }} scripts/test_durable_execution.py "$@"

# Run JavaScript scripts in V8 isolates on script hosts: deploys, routes, limits, crons, and projects.
[positional-arguments]
test-scripts *args:
    {{ python }} scripts/test_scripts.py "$@"

# Keep the objects of a script-backed durable class in SQLite on the worker as their host moves, with alarms, edge routes, and WebSockets; `--cluster` loses the worker of a shard's owner.
[positional-arguments]
test-durable-scripts *args:
    {{ python }} scripts/test_durable_scripts.py "$@"

# Commit a Python environment from a sandbox and run independent local clones of the image.
[positional-arguments]
test-image-clones *args:
    {{ python }} scripts/test_image_clones.py "$@"

# Execute queued finite jobs from a committed Python image with two application guests.
[positional-arguments]
test-image-jobs *args:
    {{ python }} scripts/test_image_jobs.py "$@"

# Serve replicas of committed Python images through queue retirement, updates, and rollback.
[positional-arguments]
test-image-services *args:
    {{ python }} scripts/test_image_services.py "$@"

# Exercise queue-only zero activation and final-worker retirement on the local host.
[positional-arguments]
test-queue-scale-zero *args:
    {{ python }} scripts/test_queue_scale_zero.py "$@"

# Exercise local warm Python sandboxes, exclusive leases, expiry, and cleanup.
[positional-arguments]
test-warm-sandbox-pools *args:
    {{ python }} scripts/test_warm_sandbox_pools.py "$@"

# Claim warm sandboxes on two workers, with settings, deploys, drains, and lost answers.
[positional-arguments]
test-pool-cluster *args:
    {{ python }} scripts/test_pool_cluster.py "$@"

# Claim warm sandboxes with and without `--no-egress` in a disposable network namespace.
[positional-arguments]
test-claim-egress *args:
    {{ python }} scripts/test_claim_egress.py "$@"

# Make and change a cluster on three Ubuntu VMs with `capsid cluster up`; needs `just release`, nested KVM, and a network.
[positional-arguments]
test-cluster-up *args:
    {{ python }} scripts/test_cluster_up.py "$@"

# Keep published ports open while the daemon restarts; needs root, as in the test VM.
[positional-arguments]
test-publisher-unit *args:
    {{ python }} scripts/test_publisher_unit.py "$@"

# Exercise finite jobs: retries, uncertain results, and recovery; a fault-injection build adds the fault cases.
[positional-arguments]
test-jobs *args:
    {{ python }} scripts/test_jobs.py "$@"

# Exercise service updates, pinned rollback, drain, and exclusive volumes.
[positional-arguments]
test-updates *args:
    {{ python }} scripts/test_updates.py "$@"

# Batches, canaries with promotion, automatic revert, liveness restarts, and command readiness.
[positional-arguments]
test-rollouts *args:
    {{ python }} scripts/test_rollouts.py "$@"

# A canary's share of traffic: `canary_traffic`, `workload traffic`, and promotion ending the split.
[positional-arguments]
test-traffic-split *args:
    {{ python }} scripts/test_traffic_split.py "$@"

# Admission hooks: script hooks that refuse or change a deploy, along a project path.
[positional-arguments]
test-admission *args:
    {{ python }} scripts/test_admission.py "$@"

# Init steps, sidecars, the pre-stop hook, and the stop grace.
[positional-arguments]
test-lifecycle *args:
    {{ python }} scripts/test_lifecycle.py "$@"

# Per-replica volumes, ordered starts, scale-down and updates from the highest ordinal, and adoption.
[positional-arguments]
test-stateful *args:
    {{ python }} scripts/test_stateful.py "$@"

# Disruption budgets: drains that move replicas one at a time, forced moves, and stop-first updates that wait.
[positional-arguments]
test-disruption *args:
    {{ python }} scripts/test_disruption.py "$@"

# A system workload: one replica on each worker with its labels, following workers as they change.
[positional-arguments]
test-system *args:
    {{ python }} scripts/test_system.py "$@"

# Named workload actions: manifest commands run through `workload action` with `workload.act`.
[positional-arguments]
test-actions *args:
    {{ python }} scripts/test_actions.py "$@"

# A stateful workload on two workers: replicas placed with their volumes, and a drain that moves one.
[positional-arguments]
test-stateful-cluster *args:
    {{ python }} scripts/test_stateful_cluster.py "$@"

# The kv store of examples/databases under partitions, delays, pauses, kills, clock steps, and ledger faults, with its history checked.
[positional-arguments]
test-faults *args:
    {{ python }} scripts/test_faults.py "$@"

# Placement on three workers: spread, taints, preferences, avoid, preemption, and a drain under the rules.
[positional-arguments]
test-placement *args:
    {{ python }} scripts/test_placement.py "$@"

# Lose the leader of three controllers during dispatch, rollout, and cleanup; needs a fault-injection build.
[positional-arguments]
test-ha *args:
    {{ python }} scripts/test_ha.py "$@"

# Run 1,000 simulated sandboxes on eight workers and lose the leader meanwhile; needs a fault-injection build.
[positional-arguments]
test-scale *args:
    {{ python }} scripts/test_scale.py "$@"

# Build the guest protocol examples as an OCI layout archive with Docker buildx.
build-ledger-image output:
    docker buildx build --build-context sdk=sdk/python --output type=oci,dest={{ output }} examples/ledgers

# Build the database examples, with both SDKs, as an OCI layout archive with Docker buildx.
build-database-image output:
    pnpm --filter @capsidjs/sdk build
    docker buildx build --build-context python=sdk/python --build-context typescript=sdk/typescript/sdk --output type=oci,dest={{ output }} examples/databases

# Build the headless-browser crawler example as an OCI layout archive with Docker buildx.
build-crawler-image output:
    docker buildx build --output type=oci,dest={{ output }} examples/crawler

# Build the image of the batch example as an OCI layout archive with Docker buildx.
build-batch-image output:
    docker buildx build --output type=oci,dest={{ output }} examples/batch

# Run one of the examples, `chat`, `batch`, `platform`, `rooms`, or `databases`, as their users would.
[positional-arguments]
test-examples *args:
    {{ python }} scripts/test_examples.py "$@"

# Run the crawler example on two workers in a disposable network namespace, and lose one of them.
[positional-arguments]
test-crawler-swarm *args:
    {{ python }} scripts/test_crawler_swarm.py "$@"

# Run the guest protocol examples in real VMs; add --enrolled to use an enrolled worker.
[positional-arguments]
test-guest-protocol *args:
    {{ python }} scripts/test_guest_protocol.py "$@"

# Build a release archive of capsid, Firecracker, and the guest assets in dist/; --version names it otherwise, for suites.
[positional-arguments]
release *args:
    {{ python }} scripts/release.py "$@"

# List the crates whose version crates.io does not have; --dry-run builds them as crates.io would, --publish publishes them.
[positional-arguments]
publish *args:
    {{ python }} scripts/publish.py "$@"

# Build the root-capable test VM (NixOS with nested KVM, Docker, and gVisor).
vm-build:
    nix build .#nixosConfigurations.capsid-test.config.system.build.vm -o .artifacts/vm/result

# Drive the test VM: up, down, ssh [-- command], or run <recipe> [args] as root in /work.
[positional-arguments]
vm *args:
    {{ python }} scripts/vm.py "$@"

# Run hostile code under gVisor and check the host stays out of reach; --runtime docker documents a plain container.
[positional-arguments]
test-gvisor *args:
    {{ python }} scripts/test_gvisor.py "$@"

# Run instances in containers through the CLI and daemon; --runtime is docker or gvisor.
[positional-arguments]
test-containers *args:
    {{ python }} scripts/test_containers.py "$@"

# Compute on this host's GPUs; --runtime is gvisor or docker.
[positional-arguments]
test-gpus *args:
    {{ python }} scripts/test_gpus.py "$@"

# Schedule pretended GPUs on three workers, and lose some of them; needs a fault-injection build and runsc.
[positional-arguments]
test-gpu-cluster *args:
    {{ python }} scripts/test_gpu_cluster.py "$@"

# Publish datasets and read and write them from gVisor sandboxes and Firecracker VMs on two workers; needs runsc and KVM.
[positional-arguments]
test-datasets *args:
    {{ python }} scripts/test_datasets.py "$@"

# Lock and build a repository's environment, run on snapshots of its tree once and fanned out, and push to an instance's box; needs KVM.
[positional-arguments]
test-dev *args:
    {{ python }} scripts/test_dev.py "$@"

# Pull from a registry that requires a login, with the password in a managed secret.
[positional-arguments]
test-registry-login *args:
    {{ python }} scripts/test_registry_login.py "$@"

# Qualify the guest storage service, quotas, fencing, and restart recovery.
[positional-arguments]
test-workspace-service *args:
    {{ python }} scripts/test_workspace_service.py "$@"

# Check CLI-driven storage creation, controller recovery, and explicit deletion.
[positional-arguments]
test-workspace-control *args:
    {{ python }} scripts/test_workspace_control.py "$@"

# Check init-owned dynamic mounts in three real VMs with fixed fixture routes.
[positional-arguments]
test-workspace-mounts *args:
    {{ python }} scripts/test_workspace_mounts.py "$@"

# Qualify CLI-owned mounts and data routes with three real local VMs.
[positional-arguments]
test-workspace-workflow *args:
    {{ python }} scripts/test_workspace_workflow.py "$@"

# Run the networking suites: private networks, faults, workers, egress, SSH, and ingress.
[positional-arguments]
test-network report_dir *args:
    {{ python }} scripts/test_all.py --only network --report-dir "$@"

# Exercise the host proxy, committed accounting reply loss, and retained cleanup without VMs.
[positional-arguments]
test-egress-proxy *args:
    cargo build --locked --package capsid-daemon --example egress_proxy --jobs 4
    {{ python }} scripts/test_egress_proxy.py "$@"

# Exercise one case of restricted egress, such as `--case workloads`; some need a fault-injection build.
[positional-arguments]
test-restricted-network *args:
    {{ python }} scripts/test_restricted_network.py "$@"

# Exercise local connection autoscaling with two small guests; a fault-injection build adds the fault cases.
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

# Give a sandbox a token and a certificate, renew and verify them, and rotate the signing key.
[positional-arguments]
test-identity *args:
    {{ python }} scripts/test_identity.py "$@"

# Put, list, and read objects from the CLI, sandboxes, and S3 clients; --cluster loses the workers that hold them.
[positional-arguments]
test-buckets *args:
    {{ python }} scripts/test_buckets.py "$@"

# KMS keys and TLS and SSH authorities from the CLI, gVisor sandboxes, and a script: access, rotation, rewrap, and the project key's rotation.
[positional-arguments]
test-kms *args:
    {{ python }} scripts/test_kms.py "$@"

# Bind secrets by name as environment and files, change them while the sandbox runs, and restart a service.
[positional-arguments]
test-secrets *args:
    {{ python }} scripts/test_secrets.py "$@"

# Database users an issuer creates for each attempt and drops when it ends, against PostgreSQL.
[positional-arguments]
test-credentials *args:
    {{ python }} scripts/test_credentials.py "$@"

# Build images from a Dockerfile in a sandbox, and run them.
[positional-arguments]
test-build *args:
    {{ python }} scripts/test_build.py "$@"

# Commit a running sandbox's changes as an image, run it, export it, and push it to a registry.
[positional-arguments]
test-commit *args:
    {{ python }} scripts/test_commit.py "$@"

# Run images in the host runtime and with `capsid run --local`, without root or KVM.
[positional-arguments]
test-host-runtime *args:
    {{ python }} scripts/test_host_runtime.py "$@"

# Plan deploys on two workers: placement, refusals per worker, --expect, and why a replica waits.
[positional-arguments]
test-plan *args:
    {{ python }} scripts/test_plan.py "$@"

# Failure lines and exit codes, and `capsid fs` on a running sandbox.
[positional-arguments]
test-agent-contract *args:
    {{ python }} scripts/test_agent_contract.py "$@"

# The SSH gateway, driven with OpenSSH: certificates, grants, and shells.
[positional-arguments]
test-ssh-gateway *args:
    {{ python }} scripts/test_ssh_gateway.py "$@"

# Sign-in for people through a fake OpenID Connect provider: login, sessions, and SSH.
[positional-arguments]
test-sign-in *args:
    {{ python }} scripts/test_sign_in.py "$@"

# The project event stream: follow, list, resume, and project isolation.
[positional-arguments]
test-events *args:
    {{ python }} scripts/test_events.py "$@"

# Meter a running instance, then refuse and stop it with budgets; check the usage export and metrics.
[positional-arguments]
test-usage *args:
    {{ python }} scripts/test_usage.py "$@"

# Check named-volume ownership, retention, management copy, and cleanup.
[positional-arguments]
test-volumes *args:
    {{ python }} scripts/test_volumes.py "$@"

# Drain a worker and move services, sandboxes, and volumes to another.
[positional-arguments]
test-node-drain *args:
    {{ python }} scripts/test_node_drain.py "$@"

# Forget a lost worker and bring its sandbox, service, and job back on another.
[positional-arguments]
test-worker-loss *args:
    {{ python }} scripts/test_worker_loss.py "$@"

# Save a snapshot of the controllers, then restore the cluster from it.
[positional-arguments]
test-cluster-snapshots *args:
    {{ python }} scripts/test_cluster_snapshots.py "$@"

# Lose controllers, certificates, and hosts, and bring the cluster back.
[positional-arguments]
test-recovery *args:
    {{ python }} scripts/test_recovery.py "$@"

# Qualify durable grouped jobs through two control-only workers and real VMs.
[positional-arguments]
test-job-groups *args:
    {{ python }} scripts/test_job_groups.py "$@"

# Drive single guests over the guest protocol without the daemon: exec, logs, stops, and launch failures.
[positional-arguments]
test-guest *args:
    {{ python }} scripts/test_guest.py "$@"

# Exercise guest readiness, publication gating, management, and controller recovery.
[positional-arguments]
test-readiness *args:
    {{ python }} scripts/test_readiness.py "$@"

# Exercise declared replica counts, routing, draining, and recovery.
[positional-arguments]
test-scaling *args:
    {{ python }} scripts/test_scaling.py "$@"

# Exercise SSH contexts against real daemons, OpenSSH, and HTTP upgrades.
[positional-arguments]
test-remote *args:
    {{ python }} scripts/test_remote.py "$@"

# Reach the API through the route to it at the edges: a URL, commands, copies, forwards, and a new leader.
[positional-arguments]
test-public-api *args:
    {{ python }} scripts/test_public_api.py "$@"

# Call services of two projects through two edges: keys, limits, waking from zero, and a lost leader.
[positional-arguments]
test-edge *args:
    {{ python }} scripts/test_edge.py "$@"

# Share one address between two edges by BGP, or with `--floating` by VRRP: failover, drains, and what stays on a host.
[positional-arguments]
test-edge-address *args:
    {{ python }} scripts/test_edge_address.py "$@"

# Certificates for route hosts from Pebble, a test ACME CA: issue, renewal, failures, and edges without a leader.
[positional-arguments]
test-acme *args:
    {{ python }} scripts/test_acme.py "$@"

# Wake services from zero through proxies and the leader while they fail.
[positional-arguments]
test-service-zero *args:
    {{ python }} scripts/test_service_zero.py "$@"

# Exercise direct mTLS service ingress across enrolled workers.
[positional-arguments]
test-remote-ingress *args:
    {{ python }} scripts/test_remote_ingress.py "$@"

# Exercise real CLI egress, publications, DNS, and recovery in a disposable network.
[positional-arguments]
test-egress *args:
    {{ python }} scripts/test_egress.py "$@"

# Kill supervisors at network setup and cleanup boundaries and check cleanup through the CLI.
[positional-arguments]
test-egress-faults *args:
    {{ python }} scripts/test_egress_faults.py "$@"

# Exercise private DNS, TCP authorization, PostgreSQL, and cleanup.
[positional-arguments]
test-private-network *args:
    {{ python }} scripts/test_private_network.py "$@"

# Qualify private TCP services across two disposable worker network namespaces.
[positional-arguments]
test-private-workers *args:
    {{ python }} scripts/test_private_workers.py "$@"

# Reject private networking on a node without network privileges.
[positional-arguments]
test-private-network-capabilities *args:
    {{ python }} scripts/test_private_network_capabilities.py "$@"
