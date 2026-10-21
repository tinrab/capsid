# cell

## Rust development

Follow [RUST_STANDARDS.md](RUST_STANDARDS.md) when writing or reviewing Rust code.
Use the [justfile](justfile) recipes for formatting, linting, builds, and tests.
Use host Rust inside `nix develop` and run Python tools through `uv`.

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
