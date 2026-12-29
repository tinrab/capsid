# The programs in a release that others wrote, with the sources they were built
# from: `licenses` has a text file for each, and `sources` a directory.
{
  pkgs,
  guest,
  firecracker,
  rustyV8Version,
}:
let
  lib = pkgs.lib;
  static = pkgs.pkgsStatic;

  # Each program and the libraries that are linked into it.
  programs = {
    kernel = [ guest.kernel ];
    busybox = [ guest.busybox ];
    umoci = [
      guest.umoci
      pkgs.go
    ];
    mke2fs = [
      guest.e2fsprogs
      static.util-linuxMinimal
    ];
    sshfs = [
      static.sshfs
      static.fuse3
      static.glib
      static.libsysprof-capture
    ];
    buildkit = [
      static.buildkit
      pkgs.go
    ];
    runc = [
      static.runc
      static.libseccomp
      pkgs.go
    ];
    cacert = [ pkgs.cacert ];
    # The C library of every static program, Capsid's own included.
    musl = [ static.musl ];
  };

  # The commits of rusty_v8's submodules at `rustyV8Version`: V8 and what is
  # linked into the prebuilt archive with it. Only their licenses are fetched.
  v8 =
    lib.mapAttrsToList
      (
        name:
        {
          url,
          rev,
          hash,
        }:
        {
          inherit name;
          source = pkgs.fetchgit {
            inherit url rev hash;
            name = "v8-${name}";
            fetchSubmodules = false;
            sparseCheckout = [
              "LICENSE*"
              "COPYING*"
              "NOTICE*"
            ];
            nonConeMode = true;
          };
        }
      )
      {
        rusty_v8 = {
          url = "https://github.com/denoland/rusty_v8";
          rev = "refs/tags/v${rustyV8Version}";
          hash = "sha256-7dyfeU6TuO5FbZfRawOf4VbY1Waxz+XoDLabbYvecQA=";
        };
        v8 = {
          url = "https://github.com/denoland/v8";
          rev = "297f7771e10071f09a77a53b3d1955957e4ceca5";
          hash = "sha256-V8Mk+wofRy5ZgtObCZ4wqimnvgEz+mbgzWQHCsI8pQ4=";
        };
        icu = {
          url = "https://chromium.googlesource.com/chromium/deps/icu";
          rev = "2a51536dfb3b448bdf3dae70c782ea2879c90904";
          hash = "sha256-nEBsZl1nY/DqOxi+CKvdnK/Th8N5q5qd77JQrzmZwpw=";
        };
        abseil-cpp = {
          url = "https://chromium.googlesource.com/chromium/src/third_party/abseil-cpp";
          rev = "9a0a43cbad88a77703bd73093011a62bbe0a6740";
          hash = "sha256-l9jSDZaskis3jo44kI6UmDco1W7hByF37W9qOpKNpHc=";
        };
        fp16 = {
          url = "https://github.com/Maratyszcza/FP16";
          rev = "782eea126dc5c755827be751a099eb01826175cf";
          hash = "sha256-LnYX8L8r12X4g5R5MlefLcgWOJ7lJ4Ze+rcgdM6SDUI=";
        };
        libcxx = {
          url = "https://chromium.googlesource.com/external/github.com/llvm/llvm-project/libcxx";
          rev = "9ba7713d3a0f1e179904c984bb626748b15e57d6";
          hash = "sha256-HfQ2oFkTn+I6nhH8OajmIHSPpBdW94YQ4vo4zqFIjUI=";
        };
        libcxxabi = {
          url = "https://chromium.googlesource.com/external/github.com/llvm/llvm-project/libcxxabi";
          rev = "440f88852530ac197479edb1463dda1916692cce";
          hash = "sha256-GAOA/+vN3WHIFBK5sNaOw/IQmpHw0jWHBuOWysVdnXs=";
        };
        libunwind = {
          url = "https://chromium.googlesource.com/external/github.com/llvm/llvm-project/libunwind";
          rev = "9e44ea2ff4f53a60c2a3d2b6f511d7bab9ab12f0";
          hash = "sha256-GrTnBXFVvhj5qSJJlmcXZTv4pSnNadZFg2e4KWUPTeU=";
        };
        fast_float = {
          url = "https://chromium.googlesource.com/external/github.com/fastfloat/fast_float";
          rev = "42f254836ee416ffcf2f4e6576260003ac33d48c";
          hash = "sha256-ltmrrjLrTarnz7WHl6GhZw6xga0DuwnUP/ueooCVeEQ=";
        };
        llvm-libc = {
          url = "https://chromium.googlesource.com/external/github.com/llvm/llvm-project/libc";
          rev = "631cc29c6dde5bafcf4b22674af6ecad67147977";
          hash = "sha256-5tMC2pU+MJfKzh79iWGqyb8skpEOcNfR2b1zKGyx1sw=";
        };
        simdutf = {
          url = "https://chromium.googlesource.com/chromium/src/third_party/simdutf";
          rev = "f7356eed293f8208c40b3c1b344a50bd70971983";
          hash = "sha256-c5ZbFXE7SjXDzz0hvocunN+zoADLNv895M4GsrHeevI=";
        };
        highway = {
          url = "https://chromium.googlesource.com/external/github.com/google/highway";
          rev = "2607d3b5b0113992fe84d3848859eae13b3b52c1";
          hash = "sha256-EFJ4Z0NYtQvSwXIAV4JStE9mptDKUXPNfRPyH75oPIg=";
        };
        partition_alloc = {
          url = "https://chromium.googlesource.com/chromium/src/base/allocator/partition_allocator";
          rev = "566ebad54d97777c36615883259a9f9d2c106d37";
          hash = "sha256-GXm1+iuUPhUpE06mbjcpfULKi1sgvoZq5DxDYen6jDU=";
        };
        dragonbox = {
          url = "https://chromium.googlesource.com/external/github.com/jk-jeon/dragonbox";
          rev = "beeeef91cf6fef89a4d4ba5e95d47ca64ccb3a44";
          hash = "sha256-FD3KEZwPAzDfCgQkRMCa1tbWiFG9C36ca+8cwtewI8k=";
        };
        rust = {
          url = "https://chromium.googlesource.com/chromium/src/third_party/rust";
          rev = "12f0fa4c0128c109163f306262e5ec3c364c4bd8";
          hash = "sha256-o7VWdff+PxaVDc56o2qHJdL9pfFYZqneJpw07NDVS2c=";
        };
      };

  part = package: {
    name = "${lib.getName package} ${lib.getVersion package}";
    source = package.src;
  };

  parts = lib.mapAttrs (_: map part) programs // {
    inherit v8;
    firecracker = [
      {
        name = "firecracker ${firecracker.version}";
        source = "${firecracker}/share/doc/firecracker";
      }
    ];
  };

  # The names of the files stay as they are in the store, so that `nix-store
  # --add-fixed` gives them the paths that the recipes in nixpkgs ask for.
  files =
    package:
    let
      directory = "${lib.getName package}-${lib.getVersion package}";
    in
    [
      {
        name = "${directory}/${package.src.name}";
        path = package.src;
      }
    ]
    ++ map (patch: {
      name = "${directory}/patches/${patch.name or (baseNameOf patch)}";
      path = patch;
    }) (package.patches or [ ]);
in
{
  licenses =
    pkgs.runCommand "capsid-third-party-licenses" { nativeBuildInputs = [ pkgs.python3 ]; }
      ''
        python3 ${./third_party_licenses.py} ${pkgs.writeText "programs.json" (builtins.toJSON parts)} $out
      '';

  sources = pkgs.linkFarm "capsid-third-party-sources" (
    lib.concatMap files (lib.unique (lib.concatLists (lib.attrValues programs)))
    ++ [
      {
        name = "nixpkgs";
        path = pkgs.path;
      }
    ]
  );
}
