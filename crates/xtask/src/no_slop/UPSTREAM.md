# Upstream provenance

This scanner is maintained in [no-slop-rs](https://github.com/tinrab/no-slop-rs).

## Design

- Rules are copied into the target repository, which owns them from then on, and local edits are policy to preserve.
- One agent skill covers fresh installs and reviewed updates, with separate procedures.
- Canonical source is synchronized into the skill's assets, and a check mode reports stale assets.
- Provenance is recorded in this file beside the code it describes.
- Agent tooling directories are excluded from scans by default.
- Rules run from `cargo xtask no-slop` on `syn` and `ra-ap-rustc_lexer`.
- Agents copy the runtime directly; there is no installer script.

## Updating and verification

This section applies to the `no-slop-rs` repository; installed copies follow the skill's update procedure instead.

After changing the scanner, run `cargo xtask sync-no-slop-skill-assets` and `cargo test --workspace --locked`.

## Installed copy

Source: the `no_slop` assets of the `install-no-slop-rs` skill, installed on 2026-11-16.
The assets state no upstream commit, so the bundle is the only identity available: the SHA-256 of `sha256sum` over its sorted files is `d94af759d91bbcd6000e782dd5c8b75890cc7db4e435a00fde97826d24acb5ed`.

Installed path: `crates/xtask/src/no_slop/`, run as `cargo xtask no-slop`.
The `xtask` package is a workspace member left out of `default-members`.

Policy in the root `Cargo.toml`:

- `no-discarded-error`, `no-inline-crate-paths`, `no-inline-sql`, `no-long-inline-tests`, `no-printed-error`, `no-runtime-builder`, `no-saturating-try-from`, `no-shared-helper-copies`, `no-unchecked-exists`, `no-unit-literal-math`, `no-unnamed-duration-kind`, `require-deny-unknown-fields`, `require-field-spacing`, and `require-named-enum` are `error`.

`just lint` runs the scanner after the formatting checks and before Clippy, passing its `--fix` and `--package` on.

`no-source-in-error-display` is on: an error's message leaves out its source, and every boundary that turns an error into text, such as the API response body, the CLI, diagnostics, persisted reasons, and guest reports, formats it with `capsid_core::ErrorReport::report`, which joins the source chain as `a: b: c`.

Local deviations to keep:

- `capitalized` in `rules/error_messages.rs` accepts a message that opens with an acronym or a constant name, such as `HTTP`, `SSH`, or `CAPSID_NATIVE_CAPSID`, since lowercasing them makes the message wrong.
- The rules `require-tests-module-last` and `require-mods-before-imports`, copied from Singe's installed copy of the scanner on 2026-11-16.
- Each rule has its own module.
  Upstream's `rules/comments.rs` is split into `rules/comments/decorative.rs`, `boilerplate.rs`, and `todos.rs`, with the comment scan they share in `rules/comments/mod.rs`; `rules/vague_names.rs` is split into `rules/vague_type_names.rs` and `rules/vague_module_names.rs`.
- `require-grouped-imports` (`rules/grouped_imports.rs`) also rejects a second group of private imports for the same kind of root, which a re-export or a comment used to hide.
  A child module's name reads as an external root, so its items are imported from `crate::`.
- `source::spans` is the one tokenize loop; `source::comments` and `fix::tokens` both read it.
- `super::super::` paths in the rule modules are written from `crate::no_slop::` instead, which `no-super-super-paths` requires.
- Local rules, one module each with unit tests that run through `testing::findings`:
    - `no-path-attributes` (`rules/path_attributes.rs`) rejects `#[path]` on a module.
    - `no-super-super-paths` (`rules/super_paths.rs`) rejects paths and imports that start with `super::super`, including `super::{super::…}` inside an import group.
    - `no-literal-io-errors` (`rules/literal_io_errors.rs`) rejects `io::Error::other(message)` and `io::Error::new(kind, message)` when the message is a string literal or `format!`, outside tests; it skips `examples/`, whose fixture programs report failures to their driver as text.
      A bare `Error::new` counts only when its first argument names an `ErrorKind`, so other types' `new` constructors are not reported.
      Where a trait fixes the return type to `io::Result`, wrap the crate's typed error, as in `io::Error::new(io::ErrorKind::InvalidData, Error::FrameLength)`.
    - `no-inline-duration-literals` (`rules/duration_literals.rs`) rejects `Duration::from_*` with a literal argument outside `const` and `static` items and tests.
      Like every rule, it reads expressions outside macro calls only, so a literal inside `select!` or `assert!` is not reported.
    - `no-inline-crate-paths` (`rules/inline_crate_paths.rs`) rejects a path of three or more segments that starts with `crate::` inside a function body, outside tests.
      Signatures, `use` declarations, and two-segment paths such as `crate::Error` are accepted.
    - `no-doc-comments` (`rules/doc_comments.rs`) rejects `///`, `//!`, `/**`, and `/*!` comments.
      It replaces upstream's `require-sentence-per-line`, which formatted doc comments the workspace does not allow.
    - Rules for conventions of the style guide that are Capsid's own:
      `require-derive-order` (`rules/derive_order.rs`), `require-store-result` (`rules/store_results.rs`), `no-library-printing` (`rules/library_printing.rs`), `no-poison-propagation` (`rules/poison_propagation.rs`), and `no-literal-routes` (`rules/literal_routes.rs`).
      `no-library-printing` skips the programs whose standard streams are their interface (`capsid`, the guest programs, and `xtask`), `main.rs` files, and anything outside a package's `src/`.
    - `no-saturating-try-from` (`rules/saturating_conversions.rs`) rejects `X::try_from(..)` or `.try_into()`, optionally through `.ok()`, followed by `unwrap_or(T::MAX)`, `unwrap_or(T::MIN)`, or `unwrap_or_else(|_| T::MAX)`, outside tests.
    - `no-shared-helper-copies` (`rules/shared_helper_copies.rs`) rejects, outside `capsid-core`, a free `is_zero` or `is_default` function, a `lock` function that takes a `Mutex` or names `PoisonError`, an `IgnoreNotFound` trait, a `KIB`, `MIB`, or `GIB` constant, and a `Result` or `TestResult` alias that boxes its error.
      It replaces `require-shared-test-result`, which kept one test alias per crate; the alias now lives only in `capsid_core::testing`.
    - `no-runtime-builder` (`rules/runtime_builders.rs`) rejects `Builder::new_current_thread`, `Builder::new_multi_thread`, and `Runtime::new` calls outside `crates/capsid-daemon/src/runtime.rs`, `main.rs` files, `tests/`, `examples/`, `benches/`, and test code.
      The other runtimes each carry a local exception that says why the code owns one.
    - `no-unit-literal-math` (`rules/unit_literal_math.rs`) rejects `*`, `/`, `*=`, `/=`, and the checked, saturating, wrapping, and rounding multiply and divide methods with a literal `1000` or `1024`, or the second or third power of either, outside tests.
      A `1024` that is not multiplied, such as a count, is accepted.
    - `no-discarded-error` (`rules/discarded_errors.rs`) reports `map_err(|_| ..)` outside tests.
    - `no-printed-error` (`rules/printed_errors.rs`) follows the names that `Err(name)` patterns and the closures of `map_err` and its siblings bind, and reports where one is printed with `{name}` or `name.to_string()`, outside tests.
      Inside an error's constructor it also reports `name.report()`, since the error belongs in `with_source`.
      `{name:?}` and `{name:#}` are accepted.
    - `no-unnamed-duration-kind` (`rules/duration_kinds.rs`) rejects a `Duration` constant or static whose name does not end in `_TIMEOUT`, `_INTERVAL`, `_DELAY`, `_GRACE`, `_TTL`, or `_MARGIN` after a subject, tests included.
    - `require-deny-unknown-fields` (`rules/unknown_fields.rs`) reports a type with named fields that derives `Deserialize` without `deny_unknown_fields`, outside tests and `capsid-oci-spec`.
      Containers with `transparent`, `from`, or `try_from`, and those with a flattened field, are accepted.
      A type that another one flattens needs a local exception, which syntax in one file cannot see, and so does a document that another party writes.
    - `require-named-enum` (`rules/named_enums.rs`) reports an enum of unit variants that derives `Serialize` or `Deserialize` instead of coming from `named_enum!`, outside tests, `capsid-oci-spec`, and `xtask`.
    - `no-inline-sql` (`rules/inline_sql.rs`) rejects a string literal that holds an SQL statement in a function body, outside tests.
      `PRAGMA` and transaction statements are accepted, and so is text inside `format!` or `concat!`.
    - `no-unchecked-exists` (`rules/unchecked_exists.rs`) rejects `exists()` without arguments, outside tests.
    - `no-long-inline-tests` (`rules/long_inline_tests.rs`) rejects an inline test module over 120 lines.
    - `require-field-spacing` (`rules/readable_spacing.rs`) asks for a blank line between the fields of a struct, and has a fix.
- `require-readable-spacing` also asks for a blank line between constants, which upstream lets stand together.
- `no-log-and-return` also recognizes `capsid_core::diagnostic::error!` and `warning!`, the workspace's only logging.
- Upstream's `no-dense-statement-runs` is removed: it found 974 runs, had no fix, and was off from the start.
