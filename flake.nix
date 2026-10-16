{
  description = "Development environment.";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    { nixpkgs, flake-utils, ... }:
    flake-utils.lib.eachSystem [ "x86_64-linux" ] (
      system:
      let
        pkgs = import nixpkgs { inherit system; };
        lib = pkgs.lib;
        gcc = pkgs.gcc15;
        llvmPkgs = pkgs.llvmPackages_20;
      in
      {
        devShells.default = (pkgs.mkShell.override { stdenv = pkgs.gcc15Stdenv; }) {
          name = "dev";

          hardeningDisable = [ "fortify" ];

          packages = with pkgs; [
            llvmPkgs.clang-tools # clangd, clang-format, clang-tidy, etc.
            llvmPkgs.clang
            llvmPkgs.lld

            # Build tools.
            cmake
            ninja
            gnumake
            pkg-config
            ccache
            bear

            # Debugging and analysis.
            gdb
            llvmPkgs.lldb
            valgrind
            cppcheck
            strace

            # Firecracker binaries, including jailer, and API/socket tools.
            firecracker
            curl
            jq
            socat

            # Host networking tools; privileged setup is still external.
            iproute2
            iptables
            nftables
            tcpdump

            # Guest filesystem/image utilities.
            e2fsprogs
            squashfsTools
            cpio
            util-linux

            # General development tools.
            git
            python3
            openssh
            nixfmt
          ];

          buildInputs = with pkgs; [
            libseccomp
            openssl
            zlib
          ];

          LIBCLANG_PATH = "${lib.getLib llvmPkgs.libclang}/lib";
          CMAKE_EXPORT_COMPILE_COMMANDS = "ON";

          shellHook = ''
            # Keep GCC as the default despite also including Clang.
            export PATH="${gcc}/bin:$PATH"
            export NIX_CC="${gcc}"
            export CC="${gcc}/bin/gcc"
            export CXX="${gcc}/bin/g++"

            # Informational only: never change host permissions from direnv.
            if [ ! -e /dev/kvm ]; then
              echo "warning: /dev/kvm is unavailable; Firecracker cannot run." >&2
            elif [ ! -r /dev/kvm ] || [ ! -w /dev/kvm ]; then
              echo "warning: Firecracker needs read/write access to /dev/kvm." >&2
            fi
          '';
        };

        # Supports: nix fmt
        formatter = pkgs.nixfmt-tree;

        # Also supports: nix run .#format
        apps.format = {
          type = "app";
          program = lib.getExe pkgs.nixfmt-tree;
          meta.description = "Format Nix files";
        };
      }
    );
}