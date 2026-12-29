# Sources of a Capsid release

This archive has the sources of what the release beside it contains, as the licenses of those programs ask for.

- `capsid/` is Capsid itself.
  Its `flake.nix` builds every program that comes with Capsid, with the kernel's configuration in `nix/guest-kernel.config` and our patch to e2fsprogs.
- `nixpkgs/` has the recipes that `flake.nix` starts from, at the commit in `capsid/flake.lock`.
- Every other directory has one program or library: its source as its authors published it, and in `patches/` what nixpkgs and Capsid change in it.

`capsid/nix/third-party.nix` says which libraries are linked into which program.

To build a program from these files, give Nix the source under the path that the recipe looks for, and build with this copy of nixpkgs:

```sh
nix-store --add-fixed sha256 capsid-guest-kernel-*/linux-*.tar.xz
nix build ./capsid#guest-kernel --override-input nixpkgs path:./nixpkgs
```

A source that is a directory takes `--recursive`:

```sh
nix-store --add-fixed --recursive sha256 sshfs-fuse-*/source
nix build ./capsid#guest-sshfs --override-input nixpkgs path:./nixpkgs
```

The other packages are `guest-busybox`, `guest-umoci`, `guest-e2fsprogs`, `guest-runc`, and `guest-buildkit`.
