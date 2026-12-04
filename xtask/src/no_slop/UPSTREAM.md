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

Installed path: `xtask/src/no_slop/`, run as `cargo xtask no-slop`.
The `xtask` package is a workspace member left out of `default-members`.

Policy in the root `Cargo.toml`:

- `no-inline-crate-paths` is `error`.

`no-source-in-error-display` is on: an error's message leaves out its source, and every boundary that turns an error into text, such as the API response body, the CLI, diagnostics, persisted reasons, and guest reports, formats it with `capsid_protocol::ErrorReport::report`, which joins the source chain as `a: b: c`.

Local deviations to keep:

- `capitalized` in `rules/error_messages.rs` accepts a message that opens with an acronym or a constant name, such as `HTTP`, `SSH`, or `CAPSID_NATIVE_CAPSID`, since lowercasing them makes the message wrong.
- The rules `require-tests-module-last` and `require-mods-before-imports`, copied from Singe's installed copy of the scanner on 2026-11-16.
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
    - The rules in `rules/conventions.rs` check conventions of the style guide that are Capsid's own:
      `require-derive-order`, `require-shared-test-result`, `require-store-result`, `no-library-printing`, `no-poison-propagation`, and `no-literal-routes`.
      `no-library-printing` skips the programs whose standard streams are their interface (`capsid`, the guest programs, and `xtask`), `main.rs` files, and anything outside a package's `src/`.
- `no-log-and-return` also recognizes `capsid_host::diagnostic::error!` and `warning!`, the workspace's only logging.
- Upstream's `no-dense-statement-runs` is removed: it found 974 runs, had no fix, and was off from the start.
