# cell

This is a fresh project, no need for backwards compatibility.
You can change anything.
It's important to implement good design early on.

## Rust development

Follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) when writing or reviewing Rust code.
Use the [justfile](justfile) recipes for formatting, linting, builds, and tests.
Use host Rust inside `nix develop` and run Python tools through `uv`.

Avoid code comments. Write one only to document a workaround or something very complicated, and then explain why.

Occasionally run `cargo sweep --maxsize 30GiB` (e.g. every third time you run tests) to clean up large target directory.
This dev machine has limited disk space.
Keep running compilation, tests, lints, etc. to a minimum by doing work in larger batches to speed up the development.

# File structure

## Thirdparty

- Kubernetes: `./thirdparty/kubernetes`

- celld: `./thirdparty/celld`

- Perplexity's SPACE: `./thirdparty/SPACE`

- NVX: `./thirdparty/nvx`
  An Ultra-Light Micro-VM Sandbox built in Rust.

- sabares: `./thirdparty/sabares`
  This is my previous attempt at building a serverless tool with Firecracker.
  It contains one possible way of interacting with Firecracker in Rust.
