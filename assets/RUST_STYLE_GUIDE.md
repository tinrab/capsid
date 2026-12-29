# Rust standards for capsid

Follow these standards when writing or reviewing first-party Rust in this repository, including tests, guest programs, and examples. Capsid runs Linux applications in Firecracker microVMs. Code must preserve the boundaries between the CLI, host controller, workers, supervisors, and guests.

Use direct, conventional Rust. Make the meaning of a value, the ownership of data, and the possible outcomes of an operation apparent at the point of use. Add an abstraction when it expresses a real concept or removes meaningful duplication.

The style rules follow the [Rust Style Guide][style] and [Rust API Guidelines][api], with organization informed by the [Google Rust Style Guide][google]. The development, lifecycle, and safety rules below are specific to capsid. Keep changes focused on the requested behavior.

## How to apply this guide

An imperative such as "use," "keep," or "do not" is a requirement. "Prefer" describes the default; depart from it for a concrete reason. "May" identifies an allowed choice. Keep exceptions narrow and explain a non-obvious exception next to the relevant code. Correctness and soundness remain requirements in every case.

Use the libraries and runtime model established by the component you are changing. Do not add a framework solely to follow a generic Rust convention. Generated code follows its generator. Treat reference checkouts in `wip/` as reference material unless the task concerns them. Examples illustrate local coding choices; excerpts assume the surrounding declarations described nearby.

## Project conventions

These choices apply across the workspace.
Where older code differs, change it to match when you touch it.
`cargo xtask no-slop` enforces the ones that syntax alone can check.

- **Platform.** Capsid builds for Linux only. Do not gate individual items on `target_os`.
- **Shared code.** A helper that two crates need lives in `capsid-core`, the bottom crate, which also builds for the musl guests.
  It holds the `named_enum!`, `uuid_id!`, `string_newtype!`, `sql_text!`, `checked_conversions!`, `failure_constructors!`, and `wrapped_errors!` macros, `Category` and `Failure`, `sync::{lock, read, write}`, `poll_until`, `IgnoreNotFound`, `files`, `procfs`, `frame`, `range::check`, `Scratch`, `Places`, `thread::JoinExt`, `throttle::Every`, `diagnostic`, `ErrorReport`, `units`, and `testing::{Result, Rng}`.
  No other crate writes its own copy of one of these.
- **Integer conversions.** Conversions between integer types are checked and named: each crate declares `capsid_core::checked_conversions!(Error { to_u64 -> u64, ... })` in its `conversion.rs` and calls `to_u64(value, "what")?`, which returns the crate's out-of-range error.
  `usize` to `u64` goes through `capsid_core::len_u64`, and a `Duration` to milliseconds through `capsid_core::millis`.
  Do not write `as` between integer types or clamp with `try_from(..).unwrap_or(X::MAX)`; where saturating is the meaning, write `saturating_*` with a comment.
  Unit factors are the `capsid_core::units` constants, such as `SECOND_MS` and `MIB`, never written-out `* 1000` or `* 1024`; a byte cap is a `u64`, and `units::bytes_usize` turns it into a `usize` in a constant for an API that takes one.
  A number that must lie in a range is checked with `capsid_core::range::check`, which names the field and prints the limits.
- **Constants and names.** A literal duration is a named constant whose name says its subject and ends in its kind, never a `Duration::from_secs(5)` in a function body.
  The kinds are `_TIMEOUT` for the longest wait, `_INTERVAL` for repeated work, `_DELAY` for a pause before trying again, `_GRACE` for the time something may still take after it should have ended, `_TTL` for the lifetime of a certificate, ticket, or lease, and `_MARGIN` for clock and renewal margins.
  A unit is part of a field's name (`_ms`, `_bytes`, `_mib`); a cap compared with a count is a `u64` named `MAX_X`.
  A `fmt` method names its formatter `formatter`, and a module that implements formatting writes `use std::fmt;` and then `fmt::Display`, `fmt::Formatter`, and `fmt::Result`.
  A module is named for its responsibility, never `utils`, `helpers`, `helper`, `common`, or `misc`.
- **System calls.** Use `rustix`; use `nix` only for a call rustix does not have, such as process-wide `setuid` in a `pre_exec` hook, and do not mix both in one file for the same kind of call.
- **Errors.** The error type follows the layer.
  Crates in the bottom three layers (shared definitions, guest programs, host primitives) each own one `thiserror` `Error` in `error.rs` with `pub type Result<T, E = Error>`.
  Storage crates return `capsid_database::{Result, StoreError}`.
  Node-runtime, cluster, controller, and binary crates return `capsid_error::{Error, Result}`, whose `capsid_core::Category` decides the HTTP status through `Error::status()`; `Error::is_infrastructure()` tells a poller whether to retry.
  Every error has the same shape: a `#[error(transparent)] Failure(capsid_core::Failure)` variant beside typed `#[from]` variants for other crates' errors, `capsid_core::failure_constructors!()` for the `invalid`, `not_found`, `conflict`, `denied`, `busy`, `quota_exceeded`, `timed_out`, `corrupt`, `internal`, `with_source`, `is_not_found`, and `is_busy` methods, a `category()`, and `impl Categorized`.
  A conversion wraps the other crate's error and unwraps only its `Io` variant, as `capsid_core::wrapped_errors!` writes it for each crate whose error has one.
  Stored state that is missing or does not parse is `corrupt`; `conflict` is for a real ownership or version mismatch.
  A type-erased error is classified by `capsid_core::category_of` or `io_category`, which find the `Failure` in its chain; an error crosses an `io::Result` boundary through `Failure::into_io` so its category survives.
  No variant carries only a `&'static str` or a `String` message; a message-only failure is a constructor call such as `Error::conflict("...")`, and a peer's reply of the wrong kind is `Error::unexpected_reply(who)`.
  A free function builds an error only when it takes arguments, or when several places fail the same way and it returns the crate's own error type; what one place calls is written there.
  Branch on an error with `is_not_found()`, `is_busy()`, or `category()`, not by matching another crate's variants, and turn an absent file or record into `None` with `capsid_core::IgnoreNotFound::ignore_not_found()`.
  `io::Error` is for I/O. Do not build `io::Error::other` for validation, conflicts, or missing records, do not carry a category in an `ErrorKind`, and do not `map_err(io::Error::other)` a typed error that already converts.
  `map_err(|_| ..)` loses a cause: convert with `#[from]`, or build the error and add `.with_source(error)`.
  Stored state that breaks its own rules is `corrupt`, a broken invariant of the code is `internal`, and `not_found` is only for what a caller named.
  An error's message leaves out its source, so an error is never printed into another error's message; code that turns an error into text for a person or a peer formats it with `capsid_core::ErrorReport::report`, which appends each `source()` as `a: b: c`.
  Error text sent across a boundary is cut with `capsid_core::truncate` or `Report::truncated`, with the limit that boundary owns, and text stored in a record goes through `reason::of`.
- **Reader names.** `find` returns `Result<T>` and fails when the record is missing, `get` returns `Option<T>`, and `list` returns a collection.
  A new record is `insert_*`, an update of an existing one is `update_*` and fails when no row changed, an insert-or-replace is `put_*`, and a removal is `delete_*`.
  Fallible constructors are `create`.
- **Time.** Use `Duration` and `Instant` inside a process.
  A wall-clock instant in a record, a wire message, a reply, or an SQL column is a `capsid_model::time::UnixMillis`, named with an `_at` suffix, which serializes as milliseconds since the epoch.
  A deadline that must not outlive the host's boot is a `BootTime`, which pairs a `BootId` with milliseconds since boot; `reached_by` is false across two boots.
  Name a `BootTime` binding `boot`, never `now`.
  Any other millisecond value in a record or wire message is a `u64` field ending in `_ms`, and retry delays come from `Backoff { initial_ms, max_ms }`.
  A CLI flag that takes a duration is named for what it limits (`--timeout`, `--lease`) and takes a value with a unit (`500ms`, `30s`, `5m`).
  Below the controller the wall clock is a parameter `now: UnixMillis`, never read inside a method; a controller request reads `now`, `wall`, and `boot` from its `capsid_controller::Context`.
- **IDs and names.** Typed IDs are UUID newtypes made with `capsid_core::uuid_id!`: `capsid-protocol` declares the IDs its messages carry and `capsid-model` the rest, and `capsid_model` re-exports both. Their SQL conversions come from `capsid_core::sql_text!` behind each crate's `sql` feature.
  Pass an ID as its type, never as a string, to look a record up or to bind it in SQL.
  A user-chosen name is a `capsid_model::Name`, which validates when it is created.
  An enum of unit variants with wire or text names, also when only serde uses them, is a `capsid_core::named_enum!`, which generates the serde names, `as_str`, `ALL`, `Display`, and a `FromStr` that lists the accepted names; a validated string type is a `capsid_core::string_newtype!` with a `create` constructor.
  State names come from the model's `kind()` methods, not from serializing a value to read its tag.
  A prepared image is identified by its `ContentDigest`: JSON and URLs carry the `sha256:<hex>` form, and file and directory names under `images/` and `artifacts/` use the bare hex.
  The store looks a record up by ID or name through `capsid_database::target::Target<Id>`; its methods take `impl Into<Target<Id>>`.
- **Validation.** `capsid_model::Validate` is the one form of validation in the model, with no inherent `validate` methods beside it. A spec that implements it is validated once, by the API or control handler that receives it, which wraps it in `Valid<T>`.
  Control messages and store methods take `Valid<T>` and do not validate it again.
  Wire messages in `capsid-protocol` validate themselves with an inherent `validate()` where they are decoded.
  The store still validates what reaches it from outside the API: records read back from the database, worker reports, and guest input.
- **Idempotency.** A mutation takes a `RequestId` when repeating it would change something again or start an operation twice; setting a value takes none, and neither does a remove that ends at once.
  An ID that is taken always replays, through `receipts::replay`, as the first step inside the write transaction: it returns the recorded result for a matching receipt, `None` for a new ID, and a conflict when the ID was used for a different request.
  A receipt stores the ID of the record it made, and its digest covers the whole request.
  A CLI command offers `--request-id` when its route takes one.
- **API routes.** Each daemon API path is declared once in the `routes!` table in `capsid_model::api::route`: each API module mounts its handlers with their access rule from it, and `capsid-client` uses its builders, which take typed arguments such as `Selector` and cannot fail.
  Do not write `"/v1/…"` literals.
  A handler passes its target and the whole request on to the control request, which validates it with `Valid::create`; the control request that reads a record is called `Get`.
  An update is a `POST` on the item's path, a remove answers with the removed record and with 404 when there is none, and an action with nothing to say answers 204.
  An item's route is guarded by `record(..)`, a list's by `collection(..)`.
  A handler answers through `ApiState::reply`, parses a header with `capsid_host::net::header::<T>`, and sends bytes with `octet_stream`; a guest channel is opened through `capsid_attempt::local_channel`, which checks the attempt.
  A cluster call implements `capsid_cluster_protocol::Call`, which ties its route to its request and reply types.
  A bodyless POST from a client is `Client::post_empty(path)`.
- **CLI.** Commands that talk to a daemon are variants of `cli::DaemonCommands`, dispatched by its one `run`.
  Arguments are parsed into typed values by clap through `FromStr`: a target is a `capsid_model::Selector`, a model enum parses through its `named_enum!` `FromStr`, and labels, pairs, durations, and rates parse in `cli/parse.rs`.
  The verbs are `create` for a new record, `put` to create or replace, `set` to change an existing one, `deploy` for a version, `inspect`, `ls`, and `rm`; what destroys stored data asks for `--yes`.
  A mutation prints one line through `show`, a list a table with its header in capitals, and a command that starts an operation waits for it unless `--detach` is given, for at most `--timeout`.
  Help text is imperative, as `#[arg(help = "...")]` and `#[command(about = "...")]`, not `//` comments.
  Output goes through `Output { json }`: `show`, `describe`, `table`, and `progress`.
  Host logic belongs in `capsid-daemon`, not in the CLI crate.
- **Controller.** The control actor runs each `capsid_controller::Request` against one `capsid_controller::Context`, which holds the state root, the store, the worker, the image, pull, pruning, and management controllers, the pool-claim waiters, the keyring, and the request's time (`now`, `wall`, `boot`).
  Each operation has its own request type with a typed reply.
  Other tasks reach the actor only through `capsid_controller::Channel` or the `ExecutionHandle` it hands out.
  Domain entry points take `&mut Context<'_>`, or `&Context<'_>` for reads, and pass it down instead of destructuring it.
  Functions below the controller layer take the state root first and the store second, `(root, store)`.
- **Store.** Each record module exposes `find_x` (fails when missing) and `get_x` (returns `Option`) by ID; scoped lookups by name go through `Named` and `named::find_named`, and a taken name is refused by `named::ensure_free`.
  A create runs in one write transaction in this order: replay the receipt, check the name, check the quota, insert.
  The write helper of a record that changes state by itself records its event, so no caller can forget it; a setting has no events.
  Statements that select a project subtree use the `in_scope!` and `in_projects!` clauses, whatever belongs to a project is counted by `quota::admit_record`, which also refuses a project that is being purged, caps of the cluster go through `records::ensure_capacity`, and the events of a record come from its `Evented` implementation through one generic `record` writer.
  A helper takes `&Connection`; only the callers of the commit hooks (`ledger_appended`, `secret_changed`) hold a `Transaction`.
  A method that reads several tables reads them inside one `connection.snapshot()` read transaction.
- **State paths.** Paths under the state root come from `capsid_host::StateRoot` and its directory types, such as `AttemptDir`, `ImageDir`, `PreparationDir`, and `PublisherDir`.
  A function that reads the layout takes `&StateRoot`; the daemon, the CLI, and test fixtures build the `StateRoot` once.
  Do not join literal file or directory names onto the root.
  Lock files are taken through `capsid_host::try_lock_file` and its siblings, which return a `FileLock` guard and refuse links, FIFOs, and loose permissions.
- **Processes and files on a node.** Use the shared helpers instead of writing the steps again:
  `capsid_core::files::atomic_write` for a durable replacement, `capsid_core::Scratch` for a temporary path removed however the work ends (`persist` keeps it), `capsid_host::clone_private` to clone into a private file, `capsid_host::named_entries` to scan a directory of ID-named entries, and `capsid_host::older_than` with `STAGING_GRACE` to sweep leftovers.
  A child process is launched through `capsid_task::spawn_helper` after `write_launch_intent()`, bound to its owner with `capsid_host::bind_to_owner` and the start token, recorded with `capsid_attempt::process::run_recorded`, waited for with `capsid_host::wait_bounded`, and stopped with `terminate_and_confirm`.
  Whether a recorded process still runs is `ProcessState::is_live()`, or `Snapshot::live(&boot)` for a supervisor; `/proc` is read only through `capsid_core::procfs`.
  Ask whether a file is there with `try_exists()?`, since `exists()` answers false when the path can't be read.
  A transfer between hosts implements `capsid_transfer::Manifest` and uses the generic `fetch`, `upload`, and `receive`.
- **Serde.** Enums use `snake_case`.
  Records, requests, replies, and wire messages use `deny_unknown_fields`; only a document that another party writes, such as a registry's or an OIDC provider's, leaves it out, with a comment that says whose it is.
  Byte fields in JSON are base64 strings, serialized with the `capsid_core::encoding` module.
  String types serialize with `#[serde(try_from = "String", into = "String")]`, and serde default functions are named `default_<field>`.
  A stored record carries a `schema_version` field and is read through `capsid_host::read_record` and the `Versioned` trait.
  A record of a process holds a `ProcessOnBoot`; one that only a boot ends names that boot in `host_boot_id`.
- **SQL.** Statements are named constants (`PUT_X`, `INSERT_X`, `UPDATE_X`, `DELETE_X`, `X_BY_ID`, `LIST_X`), except `PRAGMA` and transaction statements, and run through `capsid_database::records`; schemas live in `.sql` files beside their owner, loaded with `include_str!`.
  An `INSERT` names its columns and binds each one, instead of reading it back out of the record with `json_extract`.
  `u64` and `NonZeroU64` bind directly through rusqlite's `fallible_uint`, and caps compared with `records::count` are `u64`.
  A list that a program can grow without a person (instances, workloads, job groups, checkpoints, and egress entries) pages by ID through `records::page`; every other list answers whole, and a cap on its records bounds it.
- **Crate roots.** Modules are private, and `lib.rs` re-exports the crate's API with explicit `pub use`.
  `pub mod` is for a namespace that callers name as one, such as `route::` or `testing`.
  Never expose an item both ways.
  `lib.rs` holds declarations, re-exports, and small shared definitions; a long implementation lives in a named module.
- **Derives.** Write derives in the order `Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize`, then any others.
- **Manifests.** Sort each dependency table alphabetically, and keep test-only dependencies in `[dev-dependencies]`.
  Request only the features a crate uses.
- **Tests.** Small modules keep `#[cfg(test)] mod tests` at the end of the file; large ones declare `#[cfg(test)] mod tests;` last and put the tests in `name/tests.rs`.
  Tests split across several topic files use `name/tests/mod.rs` with the topics as its children.
  Do not use `#[path]` for tests.
  Tests return `capsid_core::testing::Result`; shared fixtures live once in the crate's `testing` module, and a `testing` feature exposes fixtures that other crates' tests use.
  Tests live in the crate that owns the code they test.
  An inline test module over 120 lines moves to `name/tests.rs`.
  Do not write tests that parse source text to keep lists in step; derive the lists from one table instead.
- **Visibility.** `lib.rs` makes a module `pub` only when another crate uses it. Everything else is private or `pub(crate)`.
  The workspace enables `unreachable_pub`, so an item that no other crate can reach is `pub(crate)` even inside a private module.
- **Paths.** Put imports at the top of the file. Do not write `super::super::` or long inline paths in function bodies.
- **Concurrency.** Network servers are Tokio tasks that serve their listener through `capsid_host::net::serve_connections` or `serve_with_permits`, under a `ServiceTask` with `CancellationToken` shutdown.
  The control actor and SQLite work stay synchronous.
  A process builds its Tokio runtime once, in its entry point; `crates/capsid-daemon/src/runtime.rs` is the helper for its helper processes.
  On the host, a long-running process waits for SIGTERM or SIGINT with `capsid_host::Shutdown`, and an await whose timeout is an error goes through `capsid_host::with_deadline`.
  A listener survives a failed `accept`: the helper in `capsid_host::net` logs it, waits `ACCEPT_RETRY_DELAY`, and goes on.
  A call to another worker goes through `PeerConnections` and has a deadline.
  A control loop that walks records hands one record's failure to `context.failures.isolate` and goes on with the next.
  A thread's panic becomes an error through `capsid_core::thread::JoinExt::join_named("what")`; a wait for a condition is `capsid_core::poll_until` or `capsid_host::poll_until_async`, not a hand loop of `sleep` and deadline checks.
  Periodic work runs through `capsid_core::throttle::Every`, and a loop that keeps failing reports through `capsid_core::diagnostic::Repeated`, which logs once per change.
  A bounded pool of work takes its permit through `capsid_host::net::admit`, which answers `busy` when the pool is full.
- **Logging.** Host crates and guest programs report background failures through `capsid_core::diagnostic::{error, warning, info}`, which write to stderr, a guest's console log.
  Only a binary's entry point prints: its output, and the error it exits with.
  Text a guest sends to the host is cut with `capsid_protocol::reason::of` or `reason::truncate`.
- **Mutex poisoning.** Every crate continues with the guarded value after a holder panicked, by locking through `capsid_core::sync::{lock, read, write}`.
  Tokio catches a task's panic and the process keeps serving, so an error on every later lock would fail each request until a restart; holders keep the guarded data consistent between statements instead.

## Contents

- [Project conventions](#project-conventions)
- [Development commands](#development-commands)
- [Lint policy](#lint-policy)
- [Crate boundaries](#crate-boundaries)
- [Formatting](#formatting)
- [Naming](#naming)
- [Imports](#imports)
- [Modules and files](#modules-and-files)
- [Functions](#functions)
- [Structs and enums](#structs-and-enums)
- [Traits and conversions](#traits-and-conversions)
- [Ownership and borrowing](#ownership-and-borrowing)
- [Control flow and expressions](#control-flow-and-expressions)
- [Iteration and collections](#iteration-and-collections)
- [Validation and errors](#validation-and-errors)
- [Panics and assertions](#panics-and-assertions)
- [Async code and Tokio](#async-code-and-tokio)
- [State retries and compatibility](#state-retries-and-compatibility)
- [Host and guest safety](#host-and-guest-safety)
- [Dependencies and features](#dependencies-and-features)
- [Text paths and numbers](#text-paths-and-numbers)
- [Documentation and comments](#documentation-and-comments)
- [Tests](#tests)
- [Attributes macros and unsafe code](#attributes-macros-and-unsafe-code)
- [Verification before handoff](#verification-before-handoff)
- [References](#references)

## Development commands

Use host Rust inside `nix develop`, or the same environment through direnv. The workspace uses edition 2024 and declares its minimum Rust version in [Cargo.toml](../Cargo.toml). [flake.nix](../flake.nix) supplies native dependencies, Firecracker, and guest build tools. Keep Rust on the host and run Python tools through `uv`.

Use [justfile](../justfile) recipes as the entry points for development checks:

| Command                                    | Purpose                                                                                                                                                            |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `just`                                     | List available recipes.                                                                                                                                            |
| `just format`                              | Format workspace Rust and project Python sources.                                                                                                                  |
| `just format-check`                        | Check Rust and Python formatting without changing files.                                                                                                           |
| `just lint`                                | Check formatting, documentation links, and Python lint, then run `cargo xtask no-slop` and workspace Clippy across all targets and features, with warnings denied. |
| `just check`                               | Type-check all workspace targets and features with the lockfile.                                                                                                   |
| `just build`                               | Build the workspace with normal features and the lockfile.                                                                                                         |
| `just build --release`                     | Build the workspace in release mode.                                                                                                                               |
| `just test`                                | Run workspace tests with all features and the lockfile, then the tests of the Python SDK.                                                                          |
| `just test private_network`                | Run Rust tests matching a filter.                                                                                                                                  |
| `just run --help`                          | Run the `capsid` package's `capsid` executable.                                                                                                                    |
| `just fixtures`                            | Build the fixtures the acceptance suites read; each rebuilds only when its inputs change.                                                                          |
| `just test-all REPORT_DIR`                 | Build with fault injection, refresh fixtures, and run every host acceptance suite.                                                                                 |
| `just vm run test-all /results/all --root` | Run the acceptance suites that need root in the test VM.                                                                                                           |
| `just test-network REPORT_DIR`             | Run the networking acceptance suites.                                                                                                                              |

`build`, `test`, `run`, `fixtures`, and `test-all` accept additional arguments, such as `--only network` or `--force python`. Invoke these variadic recipes separately so a following recipe name does not become an argument.

[scripts/dev.py](../scripts/dev.py) runs the checks that `just lint` runs before no-slop and Clippy.
Keep command descriptions aligned with the recipes.
The justfile has a recipe for every acceptance suite.

## Lint policy

The root [Cargo.toml](../Cargo.toml) defines the workspace baseline:

- `unsafe_code = "deny"`.
- `unreachable_pub`, `unused_extern_crates`, `unused_import_braces`, and `unused_qualifications` at `warn`.
- `clippy::pedantic` at `warn` with priority -1, with the cast lints `cast_lossless`, `cast_possible_truncation`, `cast_possible_wrap`, and `cast_sign_loss` named on their own.
- `clippy::absolute_paths`, `clippy::unwrap_used`, `clippy::expect_used`, `clippy::clone_on_ref_ptr`, and a subset of `clippy::nursery` at `warn`.
- A few pedantic lints at `allow`, each with its reason beside it.

A no-slop exception is a `// no-slop-allow: <rule> -- <reason>` comment on the line before the target.

Workspace members inherit these through `[lints] workspace = true`. `just lint` denies warnings across every workspace target and feature, including tests. Fix diagnostics before considering an exception.

Keep lint exceptions narrow and explain the reason. Put `#[expect(clippy::name, reason = "...")]` on the smallest item that needs it, never on a crate or module. Prefer `#[expect(..., reason = "...")]` when the diagnostic should remain present. Use `#[allow(..., reason = "...")]` when it can legitimately vary. Do not add broad warning exemptions or enable the entire Clippy restriction or nursery groups.

## Crate boundaries

Keep responsibilities in the existing workspace packages.
The [repository layout](../AGENTS.md#repository-layout) lists every package with what it owns, and the layers they form.
A package depends only on packages in its own layer or below; when a change needs an upward edge, move the item down or pass it in as a value or a trait, rather than merging the packages.

Keep substantive behavior out of CLI argument handling. Put shared host and guest contracts in `capsid-protocol` instead of duplicating their definitions. Preserve existing Linux conditional-compilation boundaries.

`capsid-oci-spec` is maintained here. Change generated models through their bindings and `crates/capsid-oci-spec/tools/generate_models.py`, which reads the pinned specification sources in `crates/capsid-oci-spec/tests/spec/`. Keep Capsid's execution, registry routing, and platform policies in their callers.

## Formatting

### Let rustfmt determine layout

Run `just format` and let Rustfmt determine line breaks, trailing commas, and indentation. Use the project's formatter configuration. Do not manually align unrelated statements or maintain a competing layout.

Use a single blank line between logical steps. Keep related statements together. Do not use decorative comment banners or large blocks of empty lines to organize a file; use modules and ordinary headings in documentation. Separate the fields of a struct with blank lines; `cargo xtask no-slop --fix` writes them.

Use `#[rustfmt::skip]` only when the layout itself communicates something important, such as a deliberately aligned data table. Explain that reason. Personal preference is not sufficient.

The [official style guide][style] defines the formatting baseline.

### Make literals readable

Separate long numeric literals into meaningful groups, such as `1_000_000` or `0xfeed_beef`. Use lowercase hexadecimal digits consistently. Name repeated literals when they represent a domain rule, unit, sentinel, or limit. Keep an obvious local value inline when a constant would add no meaning.

Use escapes for invisible or ambiguous characters. Use a raw string when it makes a literal with quotes or backslashes easier to read. Choose the smallest number of raw-string delimiters that works.

## Naming

### Use conventional Rust names

| Item                                  | Convention             | Example                                 |
| ------------------------------------- | ---------------------- | --------------------------------------- |
| Modules and source files              | `snake_case`           | `record_id.rs`                          |
| Functions, methods, fields, variables | `snake_case`           | `read_header`, `byte_len`               |
| Types, traits, enum variants          | `UpperCamelCase`       | `RecordId`, `DecodeError`, `Ready`      |
| Constants and statics                 | `SCREAMING_SNAKE_CASE` | `MAX_NAME_BYTES`                        |
| Declarative macros                    | `snake_case`           | `define_flags!`                         |
| Boolean queries                       | A predicate            | `is_empty`, `has_children`, `can_retry` |

Treat acronyms as words in type names: `HttpClient`, `Utf8Error`, and `Uuid`, not `HTTPClient` or `UUID`. Preserve established spellings in external interfaces when necessary. See the [API naming conventions][naming].

### Name the concept and the unit

Choose names that remain meaningful outside the statement where they are declared. Prefer `record_count`, `byte_offset`, and `timeout` to `n`, `pos`, and `value` when those distinctions matter.

Short names are appropriate for a small, obvious scope: an index in a simple loop, coordinates in a formula, or `T` in a generic container. Do not shorten words into unfamiliar abbreviations. Established names such as `len`, `id`, `io`, and `utf8` are fine.

Do not use vague suffixes such as `Manager`, `Helper`, `Processor`, or `Data` as a substitute for identifying a responsibility. Avoid names such as `new_value2` that describe editing history. Do not encode the storage type into a name unless it distinguishes relevant values.

Put units in the type where practical. Otherwise include them in the name: `elapsed_ms`, `size_bytes`, or `angle_radians`. Do not make a reader infer whether a number counts elements, bytes, or seconds.

### Name methods for their behavior

Use `name()` for a property accessor, not `get_name()`. Keep `get` for operations with established lookup semantics, such as a possibly missing indexed element.

Use related method names consistently:

| Behavior                                               | Typical name                   |
| ------------------------------------------------------ | ------------------------------ |
| Borrow a property                                      | `name()`, `items()`            |
| Mutably borrow a property                              | `name_mut()`, `items_mut()`    |
| Replace a property                                     | `set_name(value)`              |
| Replace and return the previous value                  | `replace_name(value)`          |
| Remove and return an owned optional value              | `take_name()`                  |
| Borrowing conversion or view                           | `as_bytes()`, `as_str()`       |
| Produce a converted value while retaining the original | `to_owned()`, `to_string()`    |
| Consume the value in a conversion                      | `into_bytes()`, `into_inner()` |

Follow the standard `as_`, `to_`, and `into_` conventions; do not use the prefixes interchangeably. Use `try_` to distinguish a fallible alternative when there is a meaningful pair. A naturally fallible operation such as `parse` or `open` does not need a redundant `try_` prefix. [Conversion naming][naming]

Use `new` for the primary constructor and descriptive names for other construction paths. A fallible constructor may return `Result` from `new`; use `try_new` when it clarifies an existing family of operations. Keep the choice consistent within the API.

For collection-like APIs, provide `is_empty` alongside `len`. Name ordinary borrowed, mutable, and consuming iteration methods `iter`, `iter_mut`, and `into_iter` when they have those meanings.

### Name generic parameters and lifetimes proportionately

Use conventional names such as `T`, `E`, `K`, and `V` for genuinely generic roles. Use names such as `Reader`, `Item`, or `Output` when a signature contains several distinct roles and the longer names help.

Elide lifetimes when Rust's rules express the intended relationship. A local `'a` is appropriate for one simple borrowing relationship. Use descriptive names such as `'input` or `'arena` when a type or signature contains several lifetimes whose roles matter. Do not add explicit lifetime parameters merely to make the signature look more complete.

## Imports

### Keep imports explicit and grouped

Group module-level imports in this order, with a blank line between groups:

1. `std`, `core`, and `alloc`.
2. External crates, including the other `capsid_*` crates.
3. Items from the current crate, through `crate::` or `super::`.

Within a group, use the formatter's ordering.
Write one `use` per root crate, with the items it needs nested in braces.

```rust
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
};

use capsid_model::{AttemptId, InstanceId};
use tokio::task::JoinHandle;

use crate::reconcile::Reconciler;
```

Prefer explicit imports. Existing split implementation modules may use `super::*` when their parent defines the shared context. Inline test modules may also use `use super::*`. Keep enum-variant imports narrowly scoped. Do not introduce a project-wide prelude or reorganize unrelated imports. Public re-exports must enumerate their intended items.

### Import types and qualify free functions

Import ordinary type names so signatures read clearly. Call functions from other modules through their module name when the origin would otherwise disappear.

```rust
use std::{fs, io, path::Path};

fn read_bytes(path: &Path) -> io::Result<Vec<u8>> {
    fs::read(path)
}
```

Do not write paths of three or more segments in code, such as `std::iter::successors(..)` or `rustix::process::geteuid()`; Clippy's `absolute_paths` refuses them. Import the parent module and name the item through it (`use std::iter;` then `iter::successors`). When two parents share a name, such as `std::io` and `rustix::io`, import the narrower item instead (`use rustix::io::Errno;`). Macros that must stay hygienic keep `$crate::` and `::core::` paths. A `Result` alias is written `use std::result;` and `result::Result<T, E>`.

Keep commonly ambiguous types qualified, such as `io::Error`, or give them a specific alias such as `IoError`. Do not rename a type just to save a few characters. Directly imported free functions are acceptable when an established API convention makes their origin clear; be consistent within the module.

### Scope trait imports to their use

A trait needed only for method resolution in one function should normally be imported there. Use `as _` when the name itself is unnecessary. Keep the import at module scope when many functions use it or signatures name the trait.

```rust
use std::fmt;

fn write_instance_count(output: &mut String, instance_count: usize) -> fmt::Result {
    use std::fmt::Write as _;

    write!(output, "instances: {instance_count}")
}
```

Use `crate::` for clear paths to other parts of the current crate. Use `super::` for a genuinely local parent relationship. Avoid long chains of `super::super::...`; they make a module's position part of every import.

## Modules and files

### Organize modules around concepts

A module should own a coherent concept, such as image validation, volume attachment, or worker reconciliation. Name it for the state or operation it owns. Reuse the existing domain modules for identities and lifecycle types.

Keep tightly related types together. Do not require one file per type. Conversely, do not let `utils`, `common`, or `helpers` become collections of unrelated code. Put a helper beside its callers until it has a clear independent responsibility.

Use the existing module layout. These paths show how responsibilities are divided in this workspace:

| Path                                    | Responsibility                                      |
| --------------------------------------- | --------------------------------------------------- |
| `crates/capsid-daemon/src/lib.rs`       | Daemon wiring module declarations                   |
| `crates/capsid-model/src/lib.rs`        | Launch specs, lifecycle types, and re-exported IDs  |
| `crates/capsid-worker/src/lib.rs`       | Worker implementation and child-module declarations |
| `crates/capsid-worker/src/retention.rs` | Retention behavior owned by the worker crate        |
| `crates/capsid/src/main.rs`             | CLI entry point and startup coordination            |
| `crates/capsid-protocol/src/lib.rs`     | Shared host and guest messages and framing          |

Keep small private helpers near their callers. A small crate may keep its implementation in `lib.rs`. Introduce a crate or shared module when it establishes a useful boundary or removes real duplication.

A module with child modules lives in `record/mod.rs` beside `record/child.rs`, never in a sibling `record.rs`; `cargo xtask no-slop` enforces this. Do not introduce `#[path]` merely to produce an unusual file hierarchy. [Rust modules][modules]

### Separate a module's public surface from its implementation

Keep implementation modules private when callers only need their exported types and functions. Re-export the deliberate public API explicitly.

The following is a parent-module excerpt:

```rust
mod decode;
mod encode;

pub use decode::{DecodeError, Decoder};
pub use encode::Encoder;
```

A parent module with several substantial children should mainly explain and expose the relationship between them. Small shared definitions may remain there. Avoid mixing a long implementation into a file whose main role is navigation.

### Use the narrowest useful visibility

Start with private items. Use `pub(crate)` for anything shared within the crate, never `pub(super)` or `pub(in path)`, and `pub` for the intended external API. Broaden visibility only as far as callers need. Do not make an item public merely for test access.

Keep fields private when construction or mutation must preserve an invariant. Public fields are appropriate for a deliberately transparent record with no hidden validity rules. A public method's signature must not accidentally expose a private implementation type or a dependency that callers should not need to know. [Visibility and privacy][visibility]

### Keep a predictable order within a file

Put module attributes first, followed by imports, declarations, implementations, and inline tests. Keep a type near its inherent implementation. Place closely related trait implementations nearby.

Within an inherent implementation, group constructors, queries, transformations, and mutation operations in a consistent order. Keep private helpers near the operations they explain. Prefer conceptual order over alphabetical order, and avoid scattering one type's methods across many files without a clear reason.

## Functions

### Give each function one coherent job

A function should express one operation at its own level of abstraction. Extract a helper when it names a meaningful step, isolates a separate rule, or removes substantial duplication. Do not extract a one-line expression merely to make a function shorter.

Keep state changes and early exits visible. A reader should not need to trace several layers of callbacks to discover that a function mutates an argument, consumes a value, or reports failure.

Choose an inherent method when the operation belongs to a type and its invariants. Use a free function when the operation has no natural owning type. Do not introduce an empty struct solely as a namespace for functions.

### Accept the data the operation needs

Use the narrowest parameter type that expresses the contract and serves the actual callers.

| Need                     | Prefer       | Avoid unless the wrapper matters |
| ------------------------ | ------------ | -------------------------------- |
| Read text                | `&str`       | `&String`                        |
| Read a sequence          | `&[T]`       | `&Vec<T>`                        |
| Modify existing elements | `&mut [T]`   | `&mut Vec<T>`                    |
| Read a filesystem path   | `&Path`      | `&PathBuf`                       |
| Borrow an inner value    | `&T`         | `&Box<T>`, `&Arc<T>`             |
| Read an optional value   | `Option<&T>` | `&Option<T>`                     |

Use the container itself when the operation needs its capabilities. For example, resizing requires `&mut Vec<T>`, replacing an optional value can require `&mut Option<T>`, and duplicating a shared handle can require access to `Arc<T>`.

Pass small `Copy` values by value. Take an owned `String`, `Vec<T>`, or other value when the function retains, transfers, or consumes it. Do not accept a borrow and then clone it unconditionally when ownership is the real contract.

```rust
fn append_suffix(output: &mut String, suffix: Option<&str>) {
    if let Some(suffix) = suffix {
        output.push_str(suffix);
    }
}
```

Callers can adapt owned optional data with `as_ref` or `as_deref`. These adapters preserve the original ownership. [Option adapters][option]

### Use generics for a useful range of inputs

Use concrete parameters by default in implementation code. Introduce `impl AsRef<Path>`, `impl Into<String>`, or `impl IntoIterator` when the accepted flexibility serves actual callers or is central to a reusable API.

Use `AsRef` for a cheap borrowed view and `Into` for an owned conversion. Convert once near the start of the function when that makes the remainder simpler. Do not add multiple conversion traits to every parameter or pass a generic conversion object through layers that only need the converted value.

Use a slice when the function needs contiguous access or simple indexing. Accept an iterator when the operation naturally consumes a sequence from different sources. The [API flexibility guidelines][flexibility] describe these choices.

Require only the bounds the operation needs. Put a bound on the method that needs it instead of the entire type when practical. Do not add `Clone`, `Send`, `Sync`, or `'static` as routine defaults. For callbacks, choose `FnOnce`, `FnMut`, or `Fn` according to how the callback is invoked.

### Make outputs express the outcome

Return a value instead of mutating an output argument unless in-place mutation, reuse of an existing destination, or an external interface is part of the operation.

Use `Option<T>` for normal absence, `Result<T, E>` for failure, and `Result<Option<T>, E>` when an operation can fail or succeed without finding a value. Do not use an empty string, zero, or an arbitrary integer as an undocumented absence or failure sentinel.

Return a named struct when several output fields have distinct meanings. A small local pair is fine when its interpretation is conventional, such as a key and value or the two parts of a split.

Return an iterator for a natural traversal or lazy transformation. Return a collection when the operation produces an owned collection or callers need that representation. Do not contort a simple operation to return `impl Iterator`.

### Make arguments understandable at call sites

Do not expose a string of positional flags or several indistinguishable primitive arguments. Use an enum for a meaningful choice and an options struct for related settings.

An API declaration and call-site excerpt:

```rust
#[derive(Clone, Copy, Debug)]
enum CaseSensitivity {
    Sensitive,
    Insensitive,
}

// The third argument now explains the choice at the call site.
// find_name(names, query, CaseSensitivity::Insensitive)
```

A boolean is appropriate when it directly represents a boolean property. The restriction concerns opaque calls such as `find_name(names, query, true)`, where the argument's meaning is hidden.

Keep required inputs explicit. Use an options struct or builder when the caller benefits from named optional settings; do not introduce a builder for every constructor.

## Structs and enums

### Represent distinct meanings with distinct types

Reuse capsid's existing identity types, including `InstanceId`, `AttemptId`, and `NodeId` in [crates/capsid-protocol/src/ids.rs](../crates/capsid-protocol/src/ids.rs). Keep an instance's identity distinct from one execution attempt, worker incarnation, or guest session. Convert external representations at the boundary that owns validation.

Use a newtype when two values have different meanings, when an invariant deserves enforcement, or when a representation should be hidden. A type alias creates another name for the same type; it does not prevent values from being mixed.

```rust
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct RecordId(u64);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Revision(u64);
```

Use an alias for a useful spelling of an existing type, such as a complicated map type or a module-local result type. Do not use an alias where the purpose is validation or type safety.

### Give meaningful records named fields

Prefer named fields when a value contains several pieces of domain data. Tuple indexing should remain obvious from the local context.

```rust
struct SourceLocation {
    line: usize,
    column: usize,
}
```

A single-field tuple struct is appropriate for a newtype. Tuples remain useful for short-lived, conventional groupings. Do not return a tuple such as `(String, usize, bool)` from a public operation when readers need to remember a field legend.

### Make invalid states difficult to construct

Use an enum for mutually exclusive states. Put data that belongs to one state in that variant. Avoid independent `Option` fields and flags whose combinations require a hidden validity table.

```rust
enum ParseState {
    Header,
    Body { remaining_bytes: usize },
    Complete,
}
```

Validate at construction and expose methods that preserve the invariant. Reuse standard invariant-bearing types such as `NonZeroUsize` when their meaning fits. Do not create a value in an invalid state and require a later `init` call to repair it.

Avoid a setter for a field when arbitrary replacement would violate the type's rules. Expose the actual operation instead. Returning `&mut` to an internal field is also permission to mutate it freely; apply the same reasoning to mutable accessors.

### Make defaults meaningful

Implement `Default` when there is a useful, valid default value. If a zero-argument `new()` produces that same value, keep `new()` and `Default` consistent.

Options structs should implement `Default` when every omitted option has a sensible meaning. Required identifiers, external resources, and validated values without a natural default should remain required inputs. Do not invent a dummy or invalid value to make `Default` available.

Derive `Default` only when the field defaults collectively express the intended default. Otherwise implement it explicitly.

### Choose extensibility deliberately

For a public enum, decide whether its variants form a closed set callers should exhaustively handle. Use `#[non_exhaustive]` when adding variants is an intended part of its evolution. Do not apply it mechanically to every enum.

For a public struct, choose whether callers should construct it with a literal or use constructors. Private fields and `#[non_exhaustive]` have different effects; select the one that expresses the contract. Keep internal models easy to match exhaustively when a new state should require changes in all relevant code. [The non_exhaustive attribute][nonexhaustive]

## Traits and conversions

### Start with inherent methods

Define a trait for a real shared capability, generic contract, dynamic interface, or extension to a type you do not own. Use inherent methods for ordinary behavior belonging to one type.

Do not create a trait for every struct. Do not use traits merely to split a large implementation into categories. A trait is a contract for implementors as well as callers; keep it focused and document any relationship among its methods.

Use generics or `impl Trait` when callers choose a concrete implementation. Use `dyn Trait` when runtime selection, heterogeneous storage, or an explicit erased interface serves the design. Do not impose one dispatch style everywhere. Check the trait's [dyn compatibility][traits] rather than assuming every trait can be made into a trait object.

Give extension traits an `Ext` suffix. Keep their methods small, unsurprising, and unlikely to collide with the underlying type's ordinary API.

### Implement standard traits when the semantics fit

Use standard contracts instead of inventing similarly named methods: `FromStr` for parsing a value from text, `From` or `TryFrom` for conversions, `Iterator` for iteration, and `Display` for an intended textual presentation.

Prefer `#[derive(...)]` when its behavior is correct. Write a manual implementation when field-by-field behavior is wrong or the derive introduces bounds the implementation does not need. Do not derive a trait just because another generic function requests it.

Review these traits deliberately:

| Trait                | Required semantic decision                                      |
| -------------------- | --------------------------------------------------------------- |
| `Debug`              | Developer-facing output; redact fields that must not be exposed |
| `Clone`              | What duplicating this value means, including shared handles     |
| `Copy`               | Implicit duplication is appropriate for this type               |
| `Default`            | There is a valid and meaningful default                         |
| `PartialEq` / `Eq`   | Equality has the promised properties                            |
| `PartialOrd` / `Ord` | Partial or total ordering matches the type's meaning            |
| `Hash`               | Values that compare equal produce equal hashes                  |

Keep equality, ordering, and hashing consistent. Do not use an arbitrary field ordering when it misrepresents the domain. The [interoperability guidelines][interoperability] and each trait's documentation define the contracts.

### Use From for infallible conversions and TryFrom for validation

Implement `From`, not `Into`, when converting into a type you can implement it for. Use `TryFrom` when conversion can fail. An infallible conversion must preserve the intended meaning; do not hide a validation panic or a surprising loss of information inside `From`.

This complete example gives a validated value one construction rule:

```rust
use std::num::NonZeroUsize;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct BatchSize(NonZeroUsize);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("batch size must be greater than zero")]
struct InvalidBatchSize;

impl TryFrom<usize> for BatchSize {
    type Error = InvalidBatchSize;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        NonZeroUsize::new(value).map(Self).ok_or(InvalidBatchSize)
    }
}

impl BatchSize {
    fn get(self) -> usize {
        self.0.get()
    }
}
```

A named constructor may delegate to the same implementation when it improves discoverability. Keep validation in one place. At a conversion call site, use a target type or a named conversion when `.into()` would leave the result unclear. [From][from] [TryFrom][tryfrom]

### Keep borrowing traits and operators unsurprising

Use `AsRef` to expose a cheap reference conversion. Implement `Borrow` only when the borrowed value preserves the equality, ordering, and hashing behavior required by that trait. They are not interchangeable convenience traits. [Borrow][borrow]

Do not use `Deref` or `DerefMut` to simulate inheritance or to expose every operation of an internal field. Use them for a deliberate pointer-like abstraction with a natural dereference target. [Deref][deref]

Overload operators only when their established meaning fits the type. Use a named method for an operation whose meaning would otherwise be hidden behind `+`, `*`, or an indexing expression.

## Ownership and borrowing

### Make ownership visible in the interface

Prefer one clear owner with borrows for temporary access. Pass ownership when the recipient must retain or consume a value. Choose `&self`, `&mut self`, or `self` according to whether an operation observes, modifies, or consumes its receiver. Small `Copy` receivers may also be taken by value for an observing operation, as in `BatchSize::get`.

Do not return references tied to an unrelated temporary. Do not extend a lifetime with a leak, a cast, or an unnecessary `'static` requirement to make an ownership error disappear. Adjust the ownership relationship or return an owned value.

Prefer an owned field when the type is meant to stand independently. Use borrowed fields when the type is intentionally a view into another value. Do not give every struct a lifetime parameter simply to avoid owning a string.

### Clone for an intentional duplicate

Use `clone()` when the code needs a duplicate and the type's cloning semantics are appropriate. Do not add clones mechanically until borrow errors disappear. First check whether the operation should borrow, consume the value, or run in a smaller scope.

A clone can be a reasonable way to simplify ownership. Keep that choice visible. Do not describe all clones as deep copies: cloning a shared handle retains the same underlying object. [Clone][clone]

Use `Rc` or `Arc` when shared ownership is part of the design. Do not wrap a value merely because it is passed to several functions; ordinary borrows often express that relationship. When cloning a shared pointer, write `Rc::clone(&value)` or `Arc::clone(&value)` so the kind of duplication is apparent.

### Keep mutation and borrows local

Use immutable bindings by default. Add `mut` where modification occurs, and keep the mutable phase as small as the operation allows.

Use a short block or helper to limit a borrow when it makes the next step clearer. Prefer ordinary borrowing before reaching for interior mutability. If interior mutability is part of a type's design, make the reason and relevant borrowing rules clear in that type.

Use shadowing for a direct refinement, such as raw text becoming parsed data, when retaining one conceptual name helps. Use different names when both values remain relevant or represent different units or meanings.

### Use take and replace for intentional moves

Use `Option::take`, `mem::take`, or `mem::replace` when moving a value out of a field while leaving a valid replacement. Do not clone a value solely to work around a move when the operation is meant to consume the original.

```rust
#[derive(Default)]
struct PendingLabel {
    label: Option<String>,
}

impl PendingLabel {
    fn take_label(&mut self) -> Option<String> {
        self.label.take()
    }
}
```

The replacement must preserve the containing type's invariant. Use `mem::take` only when the default value is valid in that position. [Option::take][option] [mem::take][take]

## Control flow and expressions

### Bind values with patterns

Use `if let` when one variant matters, `let ... else` for a guard that exits early, and `match` when several outcomes require distinct behavior. Do not check `is_some()` or `is_ok()` and then unwrap the same value.

Prefer:

```rust
fn first_name_if_nonempty(names: &[String]) -> Option<&str> {
    let name = names.first()?;
    let name = name.trim();

    if name.is_empty() {
        return None;
    }

    Some(name)
}
```

Use a pattern when the fallback needs an explicit action:

```rust
fn append_first(output: &mut String, values: &[String]) {
    let Some(first) = values.first() else {
        return;
    };

    output.push_str(first);
}
```

These forms keep the existence of a value connected to the scope where it can be used. Prefer them to a separate check whose conclusion a later operation merely assumes.

Destructure a struct or tuple when it gives used fields clear names. Use `..` for fields intentionally irrelevant to the operation. Do not bind a long list of unused fields.

### Make match coverage deliberate

Match a closed enum exhaustively when every state requires a decision. Avoid `_` when a future variant should force a review of the code.

Use a wildcard when the fallback genuinely applies to every remaining value. For a foreign `#[non_exhaustive]` enum, handle the known variants relevant to the operation and define a sensible fallback for future ones. Do not replace a meaningful case with a wildcard just to silence the compiler.

Use `matches!` for a simple predicate. Use a match guard when it keeps a condition close to the case it refines. Move substantial work out of patterns and guards so the selection logic remains readable.

### Prefer simple expressions and early exits

Use an `if` or `match` expression to choose a value instead of declaring an uninitialized binding and assigning it in each branch. Use early returns for invalid inputs and completed cases; keep the main operation at a shallow indentation level.

Use the tail expression for a function's final result. Reserve `return` for an early exit or a case where it clarifies the control flow. Do not add `return` to every match arm.

Avoid nested ternary-like expressions, long chains of `&&` and `||` with hidden side effects, and boolean comparisons such as `condition == true`. Name a compound condition when the name explains a domain rule.

Do not make an expression artificially short by hiding a mutation or failure in a helper with an innocent name.

### Use combinators when they state the operation clearly

Use `map`, `and_then`, `ok_or`, `transpose`, and related methods when they communicate a straightforward transformation. Use `match` when branches need explanation, several statements, or distinct effects.

Choose the lazy form when constructing a fallback does meaningful work: `unwrap_or_else`, `ok_or_else`, or `or_else`. Use the simpler eager form for an already available value or a trivial error constructor.

Do not turn a failed operation into absence with `.ok()` unless discarding the error category is intentional. Do not use `unwrap_or_default()` to silently accept malformed data or conceal a required value.

### Add types where inference hides a decision

Let the compiler infer obvious local types. Add an annotation when parsing, conversion, or collection construction would otherwise leave the reader guessing.

```rust
use std::num::ParseIntError;

fn parse_u32_le(input: &str) -> Result<[u8; 4], ParseIntError> {
    let value: u32 = input.parse()?;

    Ok(value.to_le_bytes())
}
```

The annotation makes the parsed integer's width explicit before its conversion to bytes. Do not add a binding only to repeat a function's return type.

Prefer an annotation on a binding when it gives a value a clear meaning. Use a turbofish such as `parse::<u32>()` or `collect::<Vec<_>>()` when that is the clearest place to specify the type. Avoid long nested type expressions in the middle of a method chain; introduce a named type or intermediate binding.

## Iteration and collections

### Iterate over the values you need

Use element iteration for element operations. Use `enumerate` when the index is also needed, `zip` for corresponding sequences, and slices or chunks when they express the algorithm.

Use indexing when positions are essential to the algorithm. Use checked access such as `get` when an index can be invalid under the function's normal contract. Direct indexing is appropriate when the surrounding code establishes the bounds.

Choose ownership explicitly:

| Form for a `Vec<T>`      | What the loop receives                 |
| ------------------------ | -------------------------------------- |
| `for item in &items`     | Shared references                      |
| `for item in &mut items` | Mutable references                     |
| `for item in items`      | Owned elements; the vector is consumed |

Do not write `0..items.len()` just to index every element. Do not use `zip` as a length check: it stops when either input ends. Validate equal lengths separately when the operation requires them. [Iterator methods][iterator]

### Use chains for transformations and loops for procedural work

A short chain is appropriate for a clear transformation, filter, or query:

```rust
fn contains_negative(values: &[i32]) -> bool {
    values.iter().any(|&value| value < 0)
}
```

Use a `for` loop when the body has several effects, meaningful branching, an early exit, or error handling that is easier to follow as statements. Do not use `map` for side effects or collect a temporary vector only to force an iterator to run.

Prefer a loop to `for_each` when the body is an ordinary sequence of statements. Name a nontrivial iterator before using it in a loop if the name explains which elements are being processed.

Keep closures short enough that the enclosing operation remains apparent. Move a substantial closure body into a named function when it has an independent meaning. Do not impose a fixed chain length; clarity depends on the operations, not the number of dots.

### Preserve failures while collecting

Collect an iterator of results into `Result<Vec<_>, _>` when any failure should fail the operation. Use `filter_map(Result::ok)` only when intentionally skipping failures is the contract and the lost information does not matter.

```rust
use std::num::ParseIntError;

fn parse_all(input: &[&str]) -> Result<Vec<u32>, ParseIntError> {
    input.iter().map(|value| value.parse()).collect()
}
```

If the operation must collect both successes and failures, write that explicitly. Do not disguise partial success as complete success. [Iterator collection][iterator]

### Use collection operations that express the intent

Use `entry` for a lookup followed by conditional insertion or modification. Use `get_mut` when updating an existing entry without insertion. Avoid repeated lookups when a single operation states the intent more clearly.

```rust
use std::collections::HashMap;

fn count_words(words: &[String]) -> HashMap<&str, usize> {
    let mut counts = HashMap::new();

    for word in words {
        *counts.entry(word.as_str()).or_insert(0) += 1;
    }

    counts
}
```

Choose ordered collections or sort explicitly when ordering is part of the result. Do not rely on `HashMap` or `HashSet` iteration order. Prefer standard collection types when their semantics fit the operation. [Standard collections][collections]

## Validation and errors

### Validate at the owning boundary

Validate CLI arguments, configuration, API input, protocol messages, persisted data, and guest responses before using them internally. Convert external values into domain types. Keep validation with the component that owns the invariant instead of repeating guards throughout internal code.

Check external lengths, offsets, and resource limits with checked conversions and arithmetic. Enforce protocol and content-size limits before allocating or reading a declared payload. Keep limits explicit when decoding guest frames, acquiring registry content, and buffering file transfers.

For editable OCI wire models, use `capsid_oci_spec::json::from_slice` for decoding with semantic validation and call `validate` after editing. Runtime models require explicit target-platform and lifecycle-stage validation. A valid OCI document does not establish that Capsid supports every requested feature.

### Choose the error type for the caller

Follow the error conventions in [Project conventions](#project-conventions). Return a concrete error when callers need to distinguish failures, and `io::Result` only where the operation is I/O. Do not introduce `anyhow` solely for context or because the code lives in a binary.

| Contract                                          | Return type                                                        |
| ------------------------------------------------- | ------------------------------------------------------------------ |
| A value may be absent                             | `Option<T>`                                                        |
| Failure cases are part of the interface           | `Result<T, SpecificError>`                                         |
| A standard error fully describes the operation    | For example, `io::Result<T>`                                       |
| An operation may fail or find no value            | `Result<Option<T>, SpecificError>`                                 |
| An existing I/O interface needs operation context | `io::Result<T>` with an error carrying that context and its source |

Apply this distinction within a binary as well as across crates. Parsing, validation, and other reusable operations still need meaningful contracts when they happen to live inside an application.

Do not return `String`, `&str`, or `()` as the error contract of a reusable fallible API. A small named error is enough for a single failure category. Do not introduce one project-wide enum that accumulates every unrelated error.

A crate error follows the shape in [Project conventions](#project-conventions):

```rust
use std::{io, result};

use capsid_core::{Categorized, Category, Failure};

pub type Result<T, E = Error> = result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Protocol(#[from] capsid_protocol::Error),
}

impl Error {
    capsid_core::failure_constructors!();

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => capsid_core::io_category(error),
            Self::Protocol(error) => error.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
```

A module-local `type Result<T> = result::Result<T, DecodeError>` is acceptable when it makes repeated signatures clearer. Keep aliases local and explicit enough that readers can identify the error type.

### Define ordinary error types with thiserror

Use the existing workspace `thiserror` dependency for project-owned error types that need derived implementations. A manual implementation is acceptable for a concrete target or dependency constraint; preserve the same `Debug`, `Display`, and `Error` contract.

Variants should describe failures the caller can understand or act on. Give fields meaningful names. Keep messages concise, normally lowercase without a final period, and include the facts that distinguish the failure. Do not expose secret or irrelevant input in a message.

This complete example preserves an integer parsing error and adds a separate validation case:

```rust
use std::num::{NonZeroUsize, ParseIntError};

#[derive(Debug, thiserror::Error)]
enum ParseLimitError {
    #[error("limit is not a valid integer")]
    InvalidInteger(#[from] ParseIntError),

    #[error("limit must be greater than zero")]
    Zero,
}

fn parse_limit(input: &str) -> Result<NonZeroUsize, ParseLimitError> {
    let value: usize = input.parse()?;
    NonZeroUsize::new(value).ok_or(ParseLimitError::Zero)
}
```

The `#[from]` conversion allows `?` to wrap `ParseIntError` and also identifies it as the source. Use this only when the conversion is unambiguous and requires no additional contextual fields. [thiserror][thiserror]

### Preserve sources and contextual fields

Retain an underlying error as an error. Do not replace it with `to_string()` or `format!` merely to propagate it. Use `#[source]`, a field named `source`, or `#[from]` as appropriate.

When wrapping needs an offset, identifier, or operation name, construct the error explicitly. This alternative parser illustrates a contextual wrapper:

```rust
use std::num::ParseIntError;

#[derive(Debug, thiserror::Error)]
#[error("field {index} is not a valid integer")]
struct FieldError {
    index: usize,
    #[source]
    source: ParseIntError,
}

fn parse_field(input: &str, index: usize) -> Result<u32, FieldError> {
    input.parse().map_err(|source| FieldError { index, source })
}
```

A nontransparent wrapper's display message should describe its own context. Do not repeat `{source}` when the same source is already exposed in the chain. Use `#[error(transparent)]` when the wrapper intentionally delegates its presentation and source behavior to the contained error. [Error sources][error] [thiserror attributes][thiserror]

Do not name a non-error field `source` on a derived error; use `input`, `origin`, or another accurate name. Keep public error fields and variants as deliberate API choices. Exposing a dependency's error type is still an API dependency even when the derive macro is an implementation detail.

### Propagate with question mark and add useful context

Use `?` when the right behavior is propagation. Use `match` to recover or distinguish categories. Use `map_err` for an intentional error conversion or contextual wrapper. Avoid a verbose match that only reconstructs `Ok` and `Err` unchanged.

Add operation or resource context where the code knows what the failed operation means. Preserve the original source and actionable category. Do not attach "operation failed" repeatedly or expose credentials, secret values, or sensitive request bodies.

Use the existing [boundary error types](../crates/capsid-error/src/lib.rs) when carrying failures across HTTP and SSH. Preserve categories such as conflict, storage exhaustion, permission denial, and timeout. Do not replace structured categories with message matching or flatten every failure into an internal error.

### Handle a failure or return it

A function that merely passes an error upward should not also report that same failure. Report it at the point that takes responsibility for presenting or handling it. Recovery may deserve its own message when it describes a distinct action.

Do not turn a failed read, decode, or authorization check into a successful default unless the contract explicitly permits absence or fallback. A timeout or disconnected client does not establish that a mutation failed to commit.

Do not discard a `Result` with `let _ =`, `.ok()`, or an empty `Err` branch without an intentional policy. When ignoring a failure is correct, make the reason visible. Do not add an elaborate wrapper just to suppress a diagnostic.

## Panics and assertions

### Keep expected failures fallible

Use `Result` for malformed input and operational failures. Use `Option` for normal absence. Avoid `unwrap`, `expect`, and `panic!` in runtime paths. Prefer a pattern, `?`, or a fallback allowed by the contract. Any necessary panic-based invariant check needs a narrow, explained exception and must not replace boundary validation.

Use `unreachable!` only when control flow or a maintained invariant rules the case out. Do not use it as a fallback for unfamiliar input or a newly added enum variant. [Panic guidance][panic]

### Make assertions explain the broken relationship

Use `assert_eq!` or `assert_ne!` for comparisons when possible. Add a message when the expected relationship needs explanation; the message should add more than a restatement of the condition.

A test or invariant-check excerpt:

```rust
assert_eq!(
    index.len(),
    records.len(),
    "rebuilding the index should create one entry for each record"
);
```

Use `debug_assert!` only for checks that may be omitted. Do not put required validation or necessary side effects inside it.

Remove reachable `todo!`, `unimplemented!`, and temporary panic placeholders from accepted code. Do not use `catch_unwind` as routine error handling. A deliberately designed panic boundary has separate constraints and does not make ordinary panic-based control flow acceptable.

Tests follow the same unwrap and expect lints as production code. Prefer result-returning tests with `?` for setup and assertions for the behavior under test. An exception still needs a narrow scope and a reason. Examples intended for users should demonstrate ordinary error propagation.

## Async code and Tokio

### Give async functions ordinary Rust interfaces

Use `async fn` for a named asynchronous operation and an async block for short local composition. Keep ordinary transformations synchronous unless an interface requires an async form. Follow the same naming, visibility, ownership, and error rules as synchronous functions.

Do not append `_async` to every name. Use a distinguishing suffix only when it clarifies an intentionally paired interface. Accept borrowed inputs when ownership is unnecessary; being async does not by itself require owned arguments.

```rust
use std::io;
use std::path::Path;

async fn load_lines(path: &Path) -> io::Result<Vec<String>> {
    let text = tokio::fs::read_to_string(path).await?;

    Ok(text.lines().map(str::to_owned).collect())
}
```

This example uses Tokio's `fs` feature. Choose async operations for async code; do not quietly replace them with blocking calls inside an `async fn`.

### Await directly when the work belongs to the current operation

Call `.await` directly when the surrounding operation needs the result. Do not introduce a spawned task merely to invoke an async function. Propagate ordinary failures with `.await?` and attach context where it explains the operation.

Use `async move` when the future should own its captures. Moving a reference moves the reference, not the referent, and does not make borrowed data `'static`.

Add `Send`, `Sync`, and `'static` bounds only when the interface requires them. `tokio::spawn` requires a `Send + 'static` future and output; a directly awaited future does not inherit those requirements merely because Tokio is in use. [Tokio spawn][spawn]

### Keep the two error layers of a task visible

Give a spawned task's handle a descriptive name and an intentional owner. Observe its result unless detachment is explicitly part of the operation's contract. Dropping a Tokio `JoinHandle` detaches the task. [JoinHandle][joinhandle]

A task returning `Result<T, E>` introduces both a join result and the operation's result. Handle both. This helper accepts an already created task:

```rust
use std::io;

use tokio::task::JoinHandle;

#[derive(Debug, thiserror::Error)]
enum LoadError {
    #[error("loader task did not complete")]
    Join(#[from] tokio::task::JoinError),

    #[error("could not load the text")]
    Read(#[from] io::Error),
}

async fn finish_load(load_task: JoinHandle<io::Result<String>>) -> Result<String, LoadError> {
    let result = load_task.await?;
    Ok(result?)
}
```

The helper uses Tokio's `rt` feature and consumes the handle. Cancelling the helper before it finishes drops the handle and detaches the task; use this signature only when that consequence is intentional. A concise `.await??` is acceptable when both conversions and their meaning are clear; separate the layers when they need different context.

Keep runtime construction at an explicit application or embedding boundary. Reusable helpers should expose async operations; do not put `#[tokio::main]` on ordinary helpers or call `block_on` from within an ordinary async function. [Tokio runtime integration][bridging]

### Bound work and make shutdown observable

Use Tokio where the component already uses asynchronous I/O. Keep blocking filesystem, database, and process work off executor threads when it can stall unrelated tasks. Give blocking work its own bounds and termination plan. Moving work into `spawn_blocking` does not make it cancellable.

Give every task, thread, child process, listener, and temporary resource an owner. Retain handles or task collections that make failure and termination observable. Bound connections, queues, message sizes, buffered bytes, and operation lifetimes. Define behavior when capacity is exhausted or a channel closes.

Keep lock scopes short. Do not hold a synchronous lock across `.await`. Prefer one owner for mutable lifecycle state. Use shared mutation only when the ownership model requires it.

Define what cancellation leaves behind, including cancellation at `select!` branches and timeouts. Dropping a future does not prove that a process, detached task, or blocking operation stopped. On shutdown, stop new admissions, cancel owned work, observe termination, and then release resources when ownership and termination evidence permit it. Retain recovery state for uncertain operations.

## State retries and compatibility

### Separate intent from observed results

Preserve the separation between controller intent, worker acceptance, supervisor observations, and guest results. A requested transition or accepted operation does not prove completion. Keep unknown outcomes explicit. Do not convert a missing response into a known application exit or an automatic new execution attempt.

Represent lifecycle alternatives with enums and state-specific data instead of flags whose combinations require undocumented rules. Keep state transitions and the durable evidence that authorizes them together.

### Preserve identity across retries and recovery

Make mutations safe to retry with the same request identity. A replayed receipt must describe the same accepted operation. Do not resolve a changed image name or select a new attempt while replaying an accepted request.

Preserve tombstones, attempt ownership, and cleanup evidence until the relevant lifecycle permits collection. Keep controller persistence, the authority journal, and worker journals consistent with their recovery contracts. A process restart or database reconstruction must not erase accepted intent or authorize duplicate execution.

Before an operation, check the current instance, attempt, worker, session, and epoch identities that authorize it. A cached route or PID alone does not prove current authority. Preserve host-boot and process-start identity checks used by supervision and cleanup. Recheck ownership at the point where it authorizes a side effect.

### Evolve formats deliberately

When changing persistent formats or wire protocols, update the applicable versions, migration logic, and compatibility tests together. Use the existing version metadata checks through `just lint`. Keep protocol and capability versions explicit. Do not infer support from successful deserialization.

Define unknown-field and default behavior per format. Strict control messages and extensible OCI documents have different compatibility rules. Do not apply `serde(default)` or `deny_unknown_fields` mechanically across both. Test old data, unsupported versions, and interrupted migration when the change affects them.

When replacing an internal API, migrate its callers and delete the old API in the same change. Add compatibility handling only where a persisted or external contract needs it.

## Host and guest safety

Preserve guest-side image materialization. Do not run extraction, mount, inspection, or repair tools on the host against untrusted image filesystems or guest-modified filesystems. Registry acquisition may verify bounded opaque content on the host. Layer extraction belongs in the builder guest.

Use the existing validated, descriptor-rooted operations in `capsid-file` for file copy and publication. A string-prefix check or a prior path validation does not prevent symlink traversal or path replacement during use. Keep digest verification, size limits, and publication rules with their owning components.

Pass subprocess arguments separately instead of constructing shell commands from user input. Preserve authentication, service permissions, explicit endpoint selection, and fail-closed behavior when authority cannot be checked. Keep secret values out of derived `Debug` output, errors, and logs.

Keep privileged host setup explicit. Diagnostic unjailed mode must remain an explicit choice with a distinct result. Do not silently fall back to it when jailer prerequisites fail. Preserve the distinction between guest behavior and qualified host containment.

## Dependencies and features

Reuse workspace dependencies and centralize shared versions in the root manifest. Enable only the features a package needs. Keep manifests and `Cargo.lock` consistent with locked builds. Do not add another error, logging, async, or test framework for an isolated convenience.

Keep guest executables small. Check host and guest target implications before adding dependencies to shared crates. Preserve existing conditional-compilation boundaries rather than pulling host-only dependencies into guest contracts.

Preserve `capsid-oci-spec`'s independent feature combinations. `crates/capsid-oci-spec/tools/check.py` runs the OCI feature matrix. Keep fault injection behind its explicit feature. All-feature tests do not qualify a normal build, so check one with `just build`.

## Text paths and numbers

### Distinguish text from bytes and paths

Use `str` and `String` for UTF-8 text, `[u8]` and `Vec<u8>` for bytes, and `Path` and `PathBuf` for filesystem paths. Use `OsStr` or `OsString` when an operating-system string is the actual value.

Do not require a path to be UTF-8 merely to pass it through the program. Join paths with path operations instead of inserting separators into strings. Make lossy conversion an explicit presentation decision, not a silent change to an identifier.

Distinguish byte offsets, Unicode scalar values, and user-perceived characters. `str::len()` counts bytes. A byte offset is not automatically a valid string boundary. Use text operations that express the intended unit. [str][str] [Path][path]

### Use formatting for readable text construction

Use `format!` for a formatted owned string and `write!` when writing formatted text into a destination. Prefer captured arguments such as `format!("item {index}")` when they keep the message clear. Use `push` and `push_str` for straightforward incremental assembly.

Use `Display` for the type's intended textual presentation and `Debug` for diagnostics. Do not treat a derived debug representation as a stable format for serialization or identifiers. [Debug formatting][debug]

### Make numeric meaning and conversion explicit

Use `usize` for ordinary in-memory lengths and indices. Use a fixed-width integer when a format or value range requires that width. Use `Duration` for a time span instead of an undocumented integer count.

Use `From` for a widening conversion and the crate's checked helpers for the rest; never `as` between integer types. Each crate declares its helpers once in `conversion.rs`, and they return the crate's out-of-range error naming the value:

```rust
// conversion.rs
capsid_core::checked_conversions!(Error { to_u32 -> u32, to_i64 -> i64 });

// a caller
fn encode_length(len: usize) -> Result<[u8; 4]> {
    let len = to_u32(len, "frame length")?;
    Ok(len.to_le_bytes())
}
```

`capsid_core::len_u64` widens a `usize` length, and `capsid_core::millis` turns a `Duration` into milliseconds. Do not clamp with `try_from(..).unwrap_or(X::MAX)`; where saturating is the intended meaning, write `saturating_*` or `min` with a comment saying why.

Choose checked, saturating, or wrapping arithmetic when the distinction matters to the operation. Do not rely on a particular build mode to define the intended overflow behavior. For floating-point values, handle NaN, infinities, and comparison according to the operation's meaning; do not mechanically substitute an epsilon comparison everywhere. [Numeric conversions][casts] [Overflow][overflow]

## Documentation and comments

### Do not write documentation comments

Do not write `///` item documentation or `//!` module documentation. The project changes too quickly for written API documentation to stay accurate; make names, types, and error variants carry the contract instead. When you change an item that has a documentation comment, delete the comment rather than updating it.

Put the conditions under which an error or panic occurs in the error type and the assertion message. For unsafe code, the `// SAFETY:` comment beside the operation is the place for its obligations.

### Avoid implementation comments

Do not write `//` comments by default. Write one only to document a workaround or something genuinely complicated, such as a subtle invariant or an ordering that would otherwise look wrong, and explain why. Remove comments that merely translate the next statement into English.

Put an assertion's useful failure explanation in its message so the explanation accompanies the failure. Put a safety argument immediately beside the unsafe operation it justifies.

Do not leave commented-out implementations in the source. A TODO should describe a specific remaining change and the reason it matters; it must not be the only specification of behavior the current code needs to provide.

### Keep examples representative

Show the intended way to use an API, including ordinary error propagation. Prefer small examples with meaningful names and enough context to understand the code. Avoid examples that require unrelated setup before the API becomes visible.

## Tests

### Write tests that state the behavior

Prefix every test function with `test_`, then name the case and expected outcome: `test_rejects_zero_batch_size`, `test_preserves_empty_fields`, or `test_returns_none_for_unknown_name`. This applies to unit, integration, and async test functions. Ordinary test helpers do not need the prefix. Keep setup local and make the assertion easy to find.

Prefer a small number of direct assertions about one behavior. Use table-driven cases when the inputs share the same contract, and include enough case context in failures to identify the input. Avoid a test helper that hides both the action and the assertion behind a generic name.

Keep unit tests beside the implementation in `#[cfg(test)] mod tests`. Use integration tests for behavior through the crate's public interface. Do not expand production visibility merely to inspect an implementation detail. [Test organization][test-organization]

The following tests belong beside the earlier `BatchSize` example:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_preserves_positive_batch_size() -> Result<(), InvalidBatchSize> {
        let size = BatchSize::try_from(8)?;

        assert_eq!(size.get(), 8);
        Ok(())
    }

    #[test]
    fn test_rejects_zero_batch_size() {
        assert_eq!(BatchSize::try_from(0), Err(InvalidBatchSize));
    }
}
```

### Assert the contract instead of incidental representation

Compare structured values and error variants when those are the contract. Do not assert an error's entire display string or a type's debug output unless that exact text is intentionally the behavior under test.

Include relevant boundary and failure cases. Test an invariant's observable consequences; do not repeat the implementation's internal steps in a second function and compare the two.

Keep inputs and ordering deterministic where the test does not concern randomness or ordering itself. Do not assume a hash collection's iteration order. For async tests, use the runtime's test facilities and explicit completion signals; an arbitrary sleep is not proof that another operation completed.

Use temporary state and isolated resources. Test retry, restart, stale ownership, cancellation, and resource exhaustion when a change affects those contracts. Add regression tests for substantive bugs. Keep related assertions together when they establish one outcome, including retained state and cleanup.

Use the existing Python acceptance drivers for CLI and real-VM behavior. Run them through `uv` inside the development environment. Keep report directories separate from disposable scratch state. Stage files on the destination filesystem when testing atomic publication, and use distinct filesystems for cross-filesystem cases.

## Attributes macros and unsafe code

### Keep attributes narrow and meaningful

Place attributes next to the item they affect. Keep derivations together and conditional compilation easy to see. Prefer one coherent conditional module to repeating a complicated condition across many unrelated items.

Use `#[cfg(...)]` when code must be excluded from a build. `cfg!(...)` produces a boolean expression; both branches of an ordinary `if` still have to type-check. [Conditional compilation][cfg]

Use `#[must_use]` when discarding a value would probably indicate a mistake, especially for a computation or operation whose effect depends on using its result. Add a useful message when the reason is not obvious. Do not annotate everything mechanically.

Keep lint exceptions on the smallest useful item or block and include a reason. Prefer `#[expect(..., reason = "...")]` when an expected diagnostic should remain present; use `#[allow(..., reason = "...")]` when a justified scope may legitimately stop producing it. Do not silence warnings across a whole crate for convenience. [Diagnostic attributes][diagnostics]

### Use macros for syntax that earns its complexity

Prefer a function, type, trait, or module when ordinary Rust expresses the operation clearly. Use a declarative macro for necessary syntactic repetition or an interface that cannot be expressed naturally as a function. Standard macros and established derives, including `thiserror`, are ordinary tools.

Keep a custom macro's expansion predictable. Do not hide a surprising `return`, `.await`, panic, or repeated evaluation of an argument. Use `$crate` for references into the defining crate when writing an exported declarative macro. [Declarative macros][macros]

### Isolate and explain unsafe operations

The workspace denies unsafe code. Use safe wrappers from existing system crates before considering an exception. Scope any necessary lint exception narrowly and document why the safe interfaces are insufficient. Keep each unsafe block as small as practical. Give it a `// SAFETY:` comment explaining why the required conditions hold at that operation.

An unsafe function still needs explicit unsafe blocks around unsafe operations.
A `// SAFETY:` comment at the function states the caller's obligations; the comments at each block explain how the implementation satisfies the operations it performs.

Treat the safe code that maintains an unsafe abstraction's invariants as part of its safety argument. Do not assume that a safe function inside the same module is irrelevant to soundness. Keep unsafe trait implementations, attributes, and foreign declarations equally explicit about their obligations. [Unsafe abstractions][nomicon] [Unsafe operations in unsafe functions][unsafe-op]

## Verification before handoff

For Rust changes, run `just lint`, the relevant tests, and `just build` before handoff, and `crates/capsid-oci-spec/tools/check.py` after changing `capsid-oci-spec`. For documentation-only changes, check affected links and command descriptions without rebuilding unrelated runtime fixtures.

For runtime changes, run the relevant acceptance driver against the rebuilt executable and guest assets. Rebuild affected fixtures instead of testing a stale binary or guest bundle. Keep source, binary, fixture, and report identities consistent.

Report which checks passed and what they establish. Record missing prerequisites and incomplete checks. An ignored test or a driver reporting `BLOCKED` is incomplete verification.

Two worker namespaces on one host establish local cluster behavior. Diagnostic unjailed runs establish guest and application behavior. Qualification on separate physical hosts and qualification of jailer containment require their own evidence. Passing source checks alone does not establish VM isolation.

## References

These sources describe the language and crate behavior used in this guide. The coding rules above are the project's own policy; a reference does not make every recommendation a language requirement.

- [Google Rust Style Guide][google] informs the organization of focused style rules.
- [Rust Style Guide][style] and [Rust API Guidelines][api] describe formatting, naming, and API conventions.
- [Rust Reference][reference] and [standard library documentation][std] define language rules and type contracts.
- [thiserror][thiserror] documents derived error implementations and source handling.
- [Tokio][tokio] documents async operations, task handles, and runtime integration.

[google]: https://google.github.io/styleguide/rustguide.html
[style]: https://doc.rust-lang.org/style-guide/
[api]: https://rust-lang.github.io/api-guidelines/
[naming]: https://rust-lang.github.io/api-guidelines/naming.html
[flexibility]: https://rust-lang.github.io/api-guidelines/flexibility.html
[interoperability]: https://rust-lang.github.io/api-guidelines/interoperability.html
[reference]: https://doc.rust-lang.org/reference/
[std]: https://doc.rust-lang.org/std/
[modules]: https://doc.rust-lang.org/reference/items/modules.html
[visibility]: https://doc.rust-lang.org/reference/visibility-and-privacy.html
[nonexhaustive]: https://doc.rust-lang.org/reference/attributes/type_system.html#the-non_exhaustive-attribute
[traits]: https://doc.rust-lang.org/reference/items/traits.html#dyn-compatibility
[from]: https://doc.rust-lang.org/std/convert/trait.From.html
[tryfrom]: https://doc.rust-lang.org/std/convert/trait.TryFrom.html
[borrow]: https://doc.rust-lang.org/std/borrow/trait.Borrow.html
[deref]: https://doc.rust-lang.org/std/ops/trait.Deref.html
[clone]: https://doc.rust-lang.org/std/clone/trait.Clone.html
[option]: https://doc.rust-lang.org/std/option/enum.Option.html
[take]: https://doc.rust-lang.org/std/mem/fn.take.html
[iterator]: https://doc.rust-lang.org/std/iter/trait.Iterator.html
[collections]: https://doc.rust-lang.org/std/collections/index.html
[thiserror]: https://docs.rs/thiserror/latest/thiserror/
[error]: https://doc.rust-lang.org/std/error/trait.Error.html
[panic]: https://doc.rust-lang.org/book/ch09-03-to-panic-or-not-to-panic.html
[tokio]: https://docs.rs/tokio/latest/tokio/
[spawn]: https://docs.rs/tokio/latest/tokio/task/fn.spawn.html
[joinhandle]: https://docs.rs/tokio/latest/tokio/task/struct.JoinHandle.html
[bridging]: https://tokio.rs/tokio/topics/bridging
[str]: https://doc.rust-lang.org/std/primitive.str.html
[path]: https://doc.rust-lang.org/std/path/struct.Path.html
[debug]: https://doc.rust-lang.org/std/fmt/trait.Debug.html
[casts]: https://doc.rust-lang.org/reference/expressions/operator-expr.html#type-cast-expressions
[overflow]: https://doc.rust-lang.org/reference/expressions/operator-expr.html#overflow
[test-organization]: https://doc.rust-lang.org/book/ch11-03-test-organization.html
[cfg]: https://doc.rust-lang.org/reference/conditional-compilation.html
[diagnostics]: https://doc.rust-lang.org/reference/attributes/diagnostics.html
[macros]: https://doc.rust-lang.org/reference/macros-by-example.html
[nomicon]: https://doc.rust-lang.org/nomicon/working-with-unsafe.html
[unsafe-op]: https://doc.rust-lang.org/edition-guide/rust-2024/unsafe-op-in-unsafe-fn.html
