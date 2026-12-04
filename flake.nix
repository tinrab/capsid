{
  description = "Development environment.";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
      ...
    }:
    flake-utils.lib.eachSystem [ "x86_64-linux" ] (
      system:
      let
        pkgs = import nixpkgs { inherit system; };
        lib = pkgs.lib;
        gcc = pkgs.gcc15;
        llvmPkgs = pkgs.llvmPackages_20;
        guestKernel = pkgs.fetchurl {
          url = "https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/20261016-5732b8331e1e-0/x86_64/vmlinux-6.1.188";
          hash = "sha256-wWKIhUx5je1GxFs8yrS8hbgEFVKrUPiZ/sutVQpkHpI=";
        };
        guestBusybox = pkgs.pkgsStatic.busybox;
        workspaceKernelConfig =
          pkgs.runCommand "capsid-workspace-kernel.config"
            {
              nativeBuildInputs = [ pkgs.python3 ];
            }
            ''
              python3 - "${guestKernel}" "$out" <<'PY'
              import sys
              import zlib
              from pathlib import Path

              data = Path(sys.argv[1]).read_bytes()
              offset = data.index(b"IKCFG_ST") + 8
              config = zlib.decompress(data[offset:], 31).decode()
              assert "# CONFIG_QFMT_V2 is not set" in config
              config = config.replace("# CONFIG_QFMT_V2 is not set", "CONFIG_QFMT_V2=y")
              Path(sys.argv[2]).write_text(config)
              PY
            '';
        workspaceKernel = pkgs.gcc14Stdenv.mkDerivation {
          pname = "capsid-workspace-kernel";
          version = "6.1.188";
          src = pkgs.fetchurl {
            url = "https://cdn.kernel.org/pub/linux/kernel/v6.x/linux-6.1.188.tar.xz";
            hash = "sha256-7U0KyxMHwjUjDInvwJTiEOYpBZP5Sn5hfyixABEBozo=";
          };
          nativeBuildInputs = with pkgs; [
            bc
            bison
            flex
            perl
            openssl
            elfutils
            python3
          ];
          postPatch = "patchShebangs scripts";
          configurePhase = ''
            runHook preConfigure
            cp ${workspaceKernelConfig} .config
            chmod u+w .config
            scripts/config --set-str LOCALVERSION "-capsid-workspaces"
            scripts/config --set-str SYSTEM_TRUSTED_KEYS ""
            scripts/config --set-str SYSTEM_REVOCATION_KEYS ""
            make olddefconfig
            grep -qx CONFIG_QFMT_V2=y .config
            runHook postConfigure
          '';
          buildPhase = ''
            runHook preBuild
            make -j"$NIX_BUILD_CORES" vmlinux \
              KBUILD_BUILD_TIMESTAMP=@1700000000 \
              KBUILD_BUILD_USER=capsid KBUILD_BUILD_HOST=capsid KBUILD_BUILD_VERSION=1
            runHook postBuild
          '';
          installPhase = ''
            mkdir -p "$out"
            cp vmlinux "$out/vmlinux"
            cp .config "$out/config"
          '';
          dontStrip = true;
          dontFixup = true;
        };
        guestUmoci = pkgs.pkgsStatic.umoci;
        # Keep mke2fs -d timestamps in the extended inode, including nanoseconds.
        guestE2fsprogs = pkgs.pkgsStatic.e2fsprogs.overrideAttrs (old: {
          patches = (old.patches or [ ]) ++ [
            (pkgs.writeText "capsid-e2fsprogs-preserve-times.patch" ''
              --- a/misc/create_inode.c
              +++ b/misc/create_inode.c
              @@ -127,3 +127,5 @@
              -	struct ext2_inode	inode;
              -
              -	retval = ext2fs_read_inode(fs, ino, &inode);
              +	struct ext2_inode_large inode;
              +
              +	memset(&inode, 0, sizeof(inode));
              +	retval = ext2fs_read_inode_full(fs, ino, (struct ext2_inode *)&inode,
              +				       sizeof(inode));
              @@ -140,5 +142,21 @@
              -	ext2fs_inode_xtime_set(&inode, i_atime, clamped_time(fs, st->st_atime));
              -	ext2fs_inode_xtime_set(&inode, i_ctime, clamped_time(fs, st->st_ctime));
              -	ext2fs_inode_xtime_set(&inode, i_mtime, clamped_time(fs, st->st_mtime));
              -
              -	retval = ext2fs_write_inode(fs, ino, &inode);
              +#define COPY_XTIME(field, source) do { \
              +        time_t seconds = clamped_time(fs, st->source.tv_sec); \
              +        long nanoseconds = st->source.tv_nsec; \
              +        if ((fs->flags2 & EXT2_FLAG2_USE_FAKE_TIME) && \
              +            st->source.tv_sec >= fs->now) \
              +                nanoseconds = 0; \
              +        if (ext2fs_inode_includes(ext2fs_inode_actual_size(&inode), \
              +                                 field ## _extra)) { \
              +                inode.field = (__u32)seconds; \
              +                inode.field ## _extra = __encode_extra_time(seconds, nanoseconds); \
              +        } else { \
              +                inode.field = (__u32)clamp(seconds, INT32_MIN, INT32_MAX); \
              +        } \
              +} while (0)
              +        COPY_XTIME(i_atime, st_atim);
              +        COPY_XTIME(i_ctime, st_ctim);
              +        COPY_XTIME(i_mtime, st_mtim);
              +#undef COPY_XTIME
              +
              +	retval = ext2fs_write_inode_full(fs, ino, (struct ext2_inode *)&inode,
              +				        sizeof(inode));
            '')
          ];
        });
        releaseCompiler = pkgs.pkgsCross.musl64.stdenv.cc;
        # The jailer needs a static VMM inside its chroot; nixpkgs builds a dynamic one.
        firecracker = pkgs.stdenvNoCC.mkDerivation (finalAttrs: {
          pname = "firecracker";
          version = "1.17.0";

          src = pkgs.fetchzip {
            url = "https://github.com/firecracker-microvm/firecracker/releases/download/v${finalAttrs.version}/firecracker-v${finalAttrs.version}-x86_64.tgz";
            hash = "sha256-KPENN5Zy+b4CI6NnAiFh87eYIwcr4ATi45fv3a2QCTU=";
          };

          dontBuild = true;
          dontFixup = true;
          installPhase = ''
            runHook preInstall
            for binary in firecracker jailer cpu-template-helper rebase-snap seccompiler-bin snapshot-editor; do
              install -Dm755 "$binary-v${finalAttrs.version}-x86_64" "$out/bin/$binary"
            done
            install -Dm644 LICENSE "$out/share/doc/firecracker/LICENSE"
            install -Dm644 NOTICE "$out/share/doc/firecracker/NOTICE"
            install -Dm644 THIRD-PARTY "$out/share/doc/firecracker/THIRD-PARTY"
            runHook postInstall
          '';

          meta = {
            description = "Official static Firecracker release and matching jailer";
            homepage = "https://firecracker-microvm.github.io/";
            license = lib.licenses.asl20;
            platforms = [ "x86_64-linux" ];
            mainProgram = "firecracker";
          };
        });
      in
      {
        packages.firecracker = firecracker;
        packages.guest-kernel = guestKernel;
        packages.guest-busybox = guestBusybox;
        packages.guest-umoci = guestUmoci;
        packages.guest-e2fsprogs = guestE2fsprogs;
        # Optional shared-workspace feasibility inputs; not part of every shell.
        packages.workspace-sshfs = pkgs.sshfs;
        packages.workspace-sftp = pkgs.pkgsStatic.openssh;
        packages.workspace-nfs = pkgs.nfs-ganesha;
        packages.workspace-transport = pkgs.socat;
        packages.workspace-kernel = workspaceKernel;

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
            patchelf # Portable dynamically linked compatibility fixtures.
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
            conntrack-tools
            dnsmasq
            slirp4netns # Internet uplink for disposable rootless acceptance nodes.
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
          CAPSID_GUEST_KERNEL = "${guestKernel}";
          CAPSID_GUEST_BUSYBOX = "${guestBusybox}/bin/busybox";
          CAPSID_GUEST_UMOCI = "${guestUmoci}/bin/umoci";
          CAPSID_GUEST_MKE2FS = "${guestE2fsprogs}/bin/mke2fs";
          # C dependencies for the portable CLI; Rust still comes from the host.
          CAPSID_RELEASE_CC = "${releaseCompiler}/bin/${releaseCompiler.targetPrefix}cc";
          CAPSID_RELEASE_CA_BUNDLE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";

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
    )
    // {
      # Root-capable test VM: `just vm-build`, then `just vm-up`.
      nixosConfigurations.capsid-test = nixpkgs.lib.nixosSystem {
        system = "x86_64-linux";
        specialArgs = {
          firecracker = self.packages.x86_64-linux.firecracker;
          guest = with self.packages.x86_64-linux; {
            kernel = "${guest-kernel}";
            busybox = "${guest-busybox}/bin/busybox";
            umoci = "${guest-umoci}/bin/umoci";
            mke2fs = "${guest-e2fsprogs}/bin/mke2fs";
          };
        };
        modules = [ ./nix/capsid-test-vm.nix ];
      };
    };
}
