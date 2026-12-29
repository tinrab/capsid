# Contributing to Capsid

Thank you for helping.
For a bug, open an issue with the commands that show it.
For a larger change, open an issue first, so that we can agree on the design before you write the code.

## Set up

You need x86-64 Linux, [rustup](https://rustup.rs), and [Nix](https://nixos.org/download/) with flakes.
`rust-toolchain.toml` names the version of Rust, and `flake.nix` has the other tools.

```sh
git clone https://github.com/tinrab/capsid
cd capsid
nix develop
just build
```

With [direnv](https://direnv.net), `direnv allow` loads the tools whenever you enter the directory.
The documentation and the TypeScript SDK also need Node and pnpm.

[Find your way around the code](https://capsid.rabzelj.com/docs/architecture/code-map) names the crate for each part of Capsid and says which crate may use which.
[AGENTS.md](AGENTS.md) has the rules of the repository, for people as well as agents.

## Make a change

Start a branch from `develop`, and open the pull request against it.
`main` holds what is released.

- Code follows [the Rust style guide](assets/RUST_STYLE_GUIDE.md), and pages in `www/docs` follow [the documentation style guide](assets/DOCS_STYLE_GUIDE.md).
- There is no backwards compatibility yet.
  When something changes, change everything that uses it and delete the old form.
- If users notice the change, update its page in `www/docs` in the same pull request.
- Write a test if nothing else would catch a mistake that matters, such as lost data or a hole in the isolation.
- Keep secrets, addresses, and paths of your machine out of commits.

## Test it

```sh
just format    # format Rust and Python
just lint      # formatting, links, repository rules, and Clippy
just test      # the tests that need no VM, root, or network
```

Tests that start real VMs are programs in `scripts/`.
They need KVM and images that `just fixtures` builds, and each has a recipe:

```sh
just fixtures
just test-cli --report-dir REPORTS
```

Run the ones that cover your change; `just --list` shows them all.
Tests that need root run in a VM made for that, never on your machine, and AGENTS.md explains how.

## Build a release

```sh
nix develop --command just release
```

This writes the files of a release to `dist/VERSION/`.
To install it on a server, copy the archive there and run:

```sh
tar -xzf capsid-VERSION-x86_64-linux.tar.gz
sudo capsid-VERSION/bin/capsid install
```

## License

Capsid is under the [Apache License 2.0](LICENSE), and so is what you contribute.
If you bring code from another project, name the project and the path it came from, and check that its license allows it.
