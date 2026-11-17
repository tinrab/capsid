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

- `no-dense-statement-runs` is `off`.
  It found 974 runs and has no fix, so satisfying it would mean blank lines chosen by a script.

`no-source-in-error-display` is on: an error's message leaves out its source, and every boundary that turns an error into text, such as the API response body, the CLI, diagnostics, persisted reasons, and guest reports, formats it with `cell_protocol::ErrorReport::report`, which joins the source chain as `a: b: c`.

Local deviations to keep:

- `capitalized` in `rules/error_messages.rs` accepts a message that opens with an acronym or a constant name, such as `HTTP`, `SSH`, or `CELL_NATIVE_CELL`, since lowercasing them makes the message wrong.
- The rules `require-tests-module-last` and `require-mods-before-imports`, copied from Singe's installed copy of the scanner on 2026-11-16.
- `super::super::` paths in the rule modules are written from `crate::no_slop::` instead, which `no-super-super-paths` requires.
- Local rules, one module each with unit tests that run through `testing::findings`:
  - `no-path-attributes` (`rules/path_attributes.rs`) rejects `#[path]` on a module.
  - `no-super-super-paths` (`rules/super_paths.rs`) rejects paths and imports that start with `super::super`.
  - `no-literal-io-errors` (`rules/literal_io_errors.rs`) rejects `io::Error::other` with a string literal or `format!` argument outside tests; it skips `examples/`, whose fixture programs report failures to their driver as text.
  - `no-inline-duration-literals` (`rules/duration_literals.rs`) rejects `Duration::from_*` with a literal argument outside `const` and `static` items and tests.
    Like every rule, it reads expressions outside macro calls only, so a literal inside `select!` or `assert!` is not reported.
