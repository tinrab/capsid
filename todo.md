# Next batch: clean up, refactor, simplify

A review of the whole `cell` workspace (about 150k lines of Rust, 34k of Python
scripts) found correctness risks in error handling and in code written in the
last batches, a lot of compatibility code the project no longer needs (every
role is built from one version, with no upgrade paths, per `versions.rs`), very
long functions and dispatch tables, and widespread style drift from
`RUST_STYLE_GUIDE.md` and `AGENTS.md`.

## Ground rules

- Behavior-preserving unless an item says otherwise. Fix a bug in its own
  change, with a test that fails before the fix.
- One concern per change, so it reviews easily: a mechanical style sweep never
  mixes with logic changes.
- No backwards compatibility: delete old paths, defaults, and tests for them;
  bump `versions::STATE` or `versions::CLUSTER` when a persisted or wire shape
  changes.
- Keep `just lint` and `just test` green after every change. After changes to
  the guest protocol, egress, restart, or cluster paths, also run
  `just test-guest-protocol` (local and `--enrolled`),
  `just test-restricted-network --vm --broker` (and `--brokered`), and
  `just test-crawler-swarm --kill-worker`.

## 1. Bugs and correctness risks

- [x] Store errors kept their category only when converted through
      `BoundaryError`; wrapped with `io::Error::other` they became `Internal`.
      `Category::retained` now recognizes a wrapped `StoreError` (fixing all 911
      wrapping sites at once), and `From<StoreError> for io::Error` exists for new
      code. Test: `error::tests`.
- [x] One decision of where an attempt's logs live: `api::select` (now
      `select_logs`). `logs::retained` became `logs::local`, which only reads a
      local attempt's files; `Action::Logs` and its actor round trip are gone, and
      the operator's logs handler reads local files outside the actor.
- [x] The ledger commit signal is owned by the controller database group
      (`ledger::Commits` in the authority's shared state, from
      `ControllerStore::ledger_commits`) and keyed by ledger. It is signalled from
      `Transaction::commit` for every accepted insert into `ledger_entries`, read
      from the changeset, so guest, operator, and controller-written appends
      (workload events) all wake their readers. Tests in `store::ledgers` and
      `guest::tests`.
- [x] The wait moved from every `GuestCall` into
      `LedgerOperation::Read { query, wait_millis }`; `GuestOperation::wait` gives
      the gateway's timeout and the deciding controller's wait.

## 2. Remove legacy and compatibility code

- [x] Capability-version negotiation: `Scheduling::{history_version,
  jobs_version, version}`, `Poll::history_version`, the `history` flag of
      `worker_command`, the finite-job worker filter, and `require_job_worker` are
      gone. The attachment poll takes the worker's report and each operation
      names the capability it needs (`Operation::capability`), replacing four
      positional booleans; its "older session" tests became capability tests.
- [x] Old-record defaults: pull and preparation failure categories,
      `GatewayKind`'s default, "older delegated removal" wording, and the
      builder's legacy `CELL_BUILDER_ERROR` text marker (the typed
      `CELL_BUILDER_FAILURE` report remains). "Use a current CLI" refusals now
      state the rule.
- [x] Wire-shape preservation: `skip_serializing_if` for egress and restart
      policies, `EgressPolicy::is_none`, and the two wire-shape tests are gone, as
      is the protocol-1 delivery test.
- [x] `versions::STATE` and `versions::CLUSTER` are now 2, so state and peers
      from before these shape changes are refused cleanly.
- [ ] Deferred: auditing the remaining 222 `serde(default)` and 129
      `skip_serializing_if`. Most are optional API input; each needs its own
      judgement, so do it with the per-resource API work in section 3.
- [x] Docs no longer describe upgrade paths: 46 paragraphs across 19 files in
      `docs/` now state what the controller and worker journal keep, without
      schema numbers, upgrade guards, or capability versions that no longer
      exist. `release-status.md` says no candidate covers the current source.
- [ ] Owner decision: delete `verification/` (101 historical reports) and
      `experiments/`? Docs still link to many reports as evidence.

## 3. Structure and readability

- [x] Positional flags: `NetworkLease::start` takes a `NetworkPlan` (options,
      public, private, restricted) instead of three constructors and a
      seven-argument `start_mode`; `api::select` takes `Purpose::{Logs, Command}`
      and splits into `select_logs` and `select_command`.
- [x] `cluster/transport/routes.rs`: one `outcome` builder replaces three
      copies of the result-to-response block; relayed guest calls have their own
      async route.
- [x] Constructors that can fail are `create` (22 types across `cell`,
      `cell-files`, `cell-registry`, `cell-p2p`, and tests).
- [x] Code from the last batches: one `ledger::MAX_READ_WAIT`; child egress
      narrowing is `EgressPolicy::permits_child`, beside `covers`.
- [x] `api::server::serve` went from 583 to about 180 lines. The state actor is
      `api::actor::Actor` with `run`, `handle(message)`, and `reconcile()`, whose
      steps are listed once with a shared `report` helper; the router and the
      shutdown signal are their own functions.
- [ ] Deferred: nesting `api::Action` (109 variants) per resource and parsing
      cluster routes into an enum. It rewrites about 400 references and every
      variant name (clippy's `enum_variant_names` rejects `PoolAction::PoolCreate`)
      to remove 15 `unreachable!` arms; do it when the API surface changes.
- [ ] Deferred: the other functions over 250 lines (list in the previous
      version of this file: `cell-cli` `instances::run`, `supervise`,
      `supervisor::run`, `job::runtime::poll_at`, ...). Split each when changing it.
- [ ] Deferred: typed errors per boundary and shared constructors for the
      repeated `invalid`, `conflict`, and `denied` helpers. Store categories
      survive wrapping now (section 1), which removes the concrete risk.
- [x] Child logs and exec replies are typed (`ChildLogs`, `ChildCommand`), with
      the same wire shape. `guest/gateway.rs` keeps the listener and service
      (352 lines); request routing moved to `guest/gateway/routes.rs`.

## 4. Style sweeps

- [x] Inline paths: imported 2,218 `crate::` and `std::` paths in `cell/src`
      and about 180 in the other crates, with types imported and free functions
      qualified by module. Left: 871 in `cell/src` (383 in tests), where the name
      is already used bare in the file, or the path is inside a nested module or
      a Linux-only module of a portable file.
- [x] No non-test module uses `use super::*;` (64 in `cell`, 6 in `cell-cli`
      replaced with explicit imports). Imports are merged into one nested group
      per root.
- [x] Long SQL literals are wrapped inside the string, so rustfmt formats the
      code around them: lines over 140 characters went from 228 to 129; the rest
      are long messages and test fixtures.
- [x] Guest image manifests are built through `image::transfer_manifest`
      (production) and `image::test_manifest` (six tests);
      `cell_image::{FIRECRACKER_VERSION, ARCHITECTURE}` replace 12 literals and
      `doctor`'s private constant.
- [x] Tests: 21 inline test modules of 150 to 655 lines moved to sibling
      `tests.rs` files; `store/remote_history_tests.rs` and
      `store/run_intent_tests.rs` are `store/tests/{remote_history,run_intent}.rs`.
- [ ] Deferred: one rule for where `CREATE TABLE` lives. Store modules own
      their tables today; `migrations.rs` holds the core ones. Decide with the
      API refactor.

## 5. Python scripts

- [x] `scripts/cluster_fixture.py` provides `enroll` (with optional DNS
      upstream and required capability) and `free_endpoint` for
      `test_guest_protocol.py`, `restricted_agents.py`, and
      `test_crawler_swarm.py`. `test_ha.py` keeps its own enrollment, which
      returns the node as well.
- [x] `test_restricted_network.py` passes its parsed options from `main` to
      `inside` and `native_guest` instead of 20 positional flags. Splitting its
      scenarios into modules stays open.
- [x] `test_guest_protocol.py` matched the swarm example's URL list by exact
      text, which broke when the TOML was reformatted; it now matches any
      layout and fails loudly if the list changes.
- [x] `scripts/check_docs.py` understands angle-bracket links (`](<...>)`),
      which the reformatted `network/README.md` uses.

## Also found

- [x] Flaky cluster tests: fixtures bound port 0, closed the socket, and let a
      service bind that port later, so a concurrent test could take it
      (`AddrInUse`, reproduced under the full suite). `testing::free_address`
      hands out ports from a per-process counter below Linux's ephemeral range;
      14 fixtures in `cluster` and `publication` use it. Five full runs passed.

## Done when

- Section 1 is fixed with tests, and sections 2 to 5 are done or deferred with
  reasons. Done.
- `just lint`, `just test`, and the acceptance runs in the ground rules pass.
  They pass: guest protocol (local and enrolled), restricted network
  (`--broker`, `--brokered`, `--agents` enrolled), and the crawler swarm with
  `--kill-worker` (local and enrolled).
