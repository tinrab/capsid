{
  description = "Capsid development shell, pinned guest inputs, and the root-capable test VM.";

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
        # Firecracker CI's kernel, used only for the configuration it embeds.
        ciKernel = pkgs.fetchurl {
          url = "https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/20261016-5732b8331e1e-0/x86_64/vmlinux-6.1.188";
          hash = "sha256-wWKIhUx5je1GxFs8yrS8hbgEFVKrUPiZ/sutVQpkHpI=";
        };
        guestBusybox = pkgs.pkgsStatic.busybox;
        guestCc = pkgs.pkgsStatic.stdenv.cc;
        # Prebuilt V8 for the `v8` crate in Cargo.lock, for the host build and
        # capsid-isolate's musl build; its build script reads this directory
        # through RUSTY_V8_ARCHIVE instead of downloading.
        rustyV8Version = "158.0.0";
        rustyV8Asset = name: hash: {
          inherit name;
          path = pkgs.fetchurl {
            url = "https://github.com/denoland/rusty_v8/releases/download/v${rustyV8Version}/${name}";
            inherit hash;
          };
        };
        rustyV8 = pkgs.linkFarm "rusty-v8-${rustyV8Version}" [
          (rustyV8Asset "librusty_v8_release_x86_64-unknown-linux-gnu.a.gz" "sha256-uJ7ZOuMcS6ZrNmC3Nt8qJ/jpOC3O7HASbxW2tV9Wvwc=")
          (rustyV8Asset "librusty_v8_release_x86_64-unknown-linux-musl.a.gz" "sha256-zt3nqmaYqVVDLdBMOwtPz22Vbt+rtg3AjNKJT5a9zWE=")
          (rustyV8Asset "src_binding_release_x86_64-unknown-linux-gnu.rs" "sha256-L76Vrq4SmiFbAfWTREO+EJHxK9j8fT5aWZ6OHFL0FAM=")
          (rustyV8Asset "src_binding_release_x86_64-unknown-linux-musl.rs" "sha256-L76Vrq4SmiFbAfWTREO+EJHxK9j8fT5aWZ6OHFL0FAM=")
        ];
        # The CI configuration with disk quotas, which workspaces need.
        guestKernelConfig =
          pkgs.runCommand "capsid-guest-kernel.config"
            {
              nativeBuildInputs = [ pkgs.python3 ];
            }
            ''
              python3 - "${ciKernel}" "$out" <<'PY'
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
        # The one kernel every Firecracker guest boots.
        guestKernel = pkgs.gcc14Stdenv.mkDerivation {
          pname = "capsid-guest-kernel";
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
            cp ${guestKernelConfig} .config
            chmod u+w .config
            scripts/config --set-str LOCALVERSION "-capsid"
            scripts/config --set-str SYSTEM_TRUSTED_KEYS ""
            scripts/config --set-str SYSTEM_REVOCATION_KEYS ""
            # Volumes are encrypted in the guest with dm-crypt.
            scripts/config --enable MD --enable BLK_DEV_DM --enable DM_CRYPT
            make olddefconfig
            grep -qx CONFIG_QFMT_V2=y .config
            grep -qx CONFIG_DM_CRYPT=y .config
            grep -qx CONFIG_CRYPTO_XTS=y .config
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
        # Under fake time, atime and ctime take the mtime, so the time a tree
        # was unpacked never reaches the disk.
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
              @@ -140,5 +142,26 @@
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
              +        if (fs->flags2 & EXT2_FLAG2_USE_FAKE_TIME) {
              +                COPY_XTIME(i_atime, st_mtim);
              +                COPY_XTIME(i_ctime, st_mtim);
              +        } else {
              +                COPY_XTIME(i_atime, st_atim);
              +                COPY_XTIME(i_ctime, st_ctim);
              +        }
              +        COPY_XTIME(i_mtime, st_mtim);
              +#undef COPY_XTIME
              +
              +	retval = ext2fs_write_inode_full(fs, ino, (struct ext2_inode *)&inode,
              +				        sizeof(inode));
            '')
          ];
        });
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
        # The hosts of `scripts/test_cluster_up.py`.
        packages.ubuntu-image = pkgs.fetchurl {
          url = "https://cloud-images.ubuntu.com/releases/noble/release-20261213/ubuntu-24.04-server-cloudimg-amd64.img";
          sha256 = "ce8aacfc51dca2628edf87901336f21d0443bb9961d8523e727f33d76c2c77e2";
        };
        packages.guest-kernel = guestKernel;
        packages.guest-busybox = guestBusybox;
        packages.rusty-v8 = rustyV8;
        packages.guest-umoci = guestUmoci;
        packages.guest-e2fsprogs = guestE2fsprogs;
        # Optional shared-workspace feasibility inputs; not part of every shell.
        packages.workspace-sshfs = pkgs.sshfs;
        packages.workspace-sftp = pkgs.pkgsStatic.openssh;
        packages.workspace-nfs = pkgs.nfs-ganesha;
        packages.workspace-transport = pkgs.socat;

        devShells.default = (pkgs.mkShell.override { stdenv = pkgs.gcc15Stdenv; }) {
          name = "dev";

          hardeningDisable = [ "fortify" ];

          packages = with pkgs; [
            llvmPkgs.clang
            llvmPkgs.lld

            # Native build tools; aws-lc-sys builds with cmake.
            cmake
            ninja
            gnumake
            pkg-config

            # Debugging and analysis.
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
            passt # pasta: the uplink of a confined sandbox.

            # BGP and VRRP for the addresses that edges share.
            bird2
            keepalived

            # A test ACME CA and its mock DNS, for the edge's certificates.
            pebble

            # Guest filesystem/image utilities.
            e2fsprogs
            util-linux

            # General development tools.
            git
            python3
            openssh

            # Formats Markdown and JSON for `just format`.
            oxfmt
          ];

          buildInputs = with pkgs; [
            openssl
          ];

          LIBCLANG_PATH = "${lib.getLib llvmPkgs.libclang}/lib";
          CAPSID_GUEST_KERNEL = "${guestKernel}/vmlinux";
          CAPSID_GUEST_SSHFS = "${pkgs.sshfs}";
          CAPSID_GUEST_BUILDKIT = "${pkgs.buildkit}";
          CAPSID_GUEST_RUNC = "${pkgs.runc}";
          CAPSID_GUEST_CACERT = "${pkgs.cacert}";
          CAPSID_GUEST_BUSYBOX = "${guestBusybox}/bin/busybox";
          CAPSID_GUEST_UMOCI = "${guestUmoci}/bin/umoci";
          CAPSID_GUEST_MKE2FS = "${guestE2fsprogs}/bin/mke2fs";
          RUSTY_V8_ARCHIVE = "${rustyV8}";
          # Static, so a sandbox of any image runs it.
          CAPSID_LITESTREAM = "${pkgs.pkgsStatic.litestream}/bin/litestream";
          # C code in guest programs, such as SQLite in capsid-isolate, needs
          # musl's headers; the host compiler would link glibc's symbols.
          CC_x86_64_unknown_linux_musl = "${guestCc}/bin/x86_64-unknown-linux-musl-cc";
          AR_x86_64_unknown_linux_musl = "${guestCc}/bin/x86_64-unknown-linux-musl-ar";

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
      }
    )
    // {
      # Root-capable test VM: `just vm-build`, then `just vm up`.
      nixosConfigurations.capsid-test = nixpkgs.lib.nixosSystem {
        system = "x86_64-linux";
        specialArgs = {
          firecracker = self.packages.x86_64-linux.firecracker;
          guest = with self.packages.x86_64-linux; {
            kernel = "${guest-kernel}/vmlinux";
            sshfs = "${workspace-sshfs}";
            buildkit = "${nixpkgs.legacyPackages.x86_64-linux.buildkit}";
            runc = "${nixpkgs.legacyPackages.x86_64-linux.runc}";
            cacert = "${nixpkgs.legacyPackages.x86_64-linux.cacert}";
            busybox = "${guest-busybox}/bin/busybox";
            umoci = "${guest-umoci}/bin/umoci";
            mke2fs = "${guest-e2fsprogs}/bin/mke2fs";
          };
        };
        modules = [ ./nix/capsid-test-vm.nix ];
      };
    };
}
