# A second Linux kernel for native-node acceptance, without host filesystem shares.
# Read only flake.lock: fetching the workspace as a path flake would copy target/.
{
  sshPublicKey,
  sshPort ? 22222,
  workerScratchMiB ? null,
  nixpkgs ?
    (builtins.fetchTree (builtins.fromJSON (builtins.readFile ../flake.lock)).nodes.nixpkgs.locked)
    .outPath,
}:
let
  machine = import (nixpkgs + "/nixos") {
    system = "x86_64-linux";
    configuration =
      { lib, pkgs, ... }:
      {
        imports = [ (nixpkgs + "/nixos/modules/virtualisation/qemu-vm.nix") ];
        system.stateVersion = "26.05";
        networking.hostName = "cell-qualification-node";
        documentation.enable = false;
        nix.enable = false;
        environment.defaultPackages = lib.mkForce [ ];
        environment.systemPackages = [ pkgs.python3 ];

        # Optional bounded writable state for ENOSPC acceptance. This filesystem
        # is wholly inside the disposable VM and never shares host directories.
        virtualisation.fileSystems = lib.optionalAttrs (workerScratchMiB != null) {
          "/var/tmp" = {
            device = "tmpfs";
            fsType = "tmpfs";
            options = [ "size=${toString workerScratchMiB}M" "mode=1777" ];
          };
        };
        boot.kernelModules = [ "kvm-intel" ];
        virtualisation = {
          memorySize = 4096;
          cores = 2;
          diskSize = 8192;
          graphics = false;
          useNixStoreImage = true;
          mountHostNixStore = false;
          writableStore = false;
          sharedDirectories = lib.mkForce { };
          qemu.options = [ "-cpu host" ];
          forwardPorts = [
            {
              from = "host";
              host.address = "127.0.0.1";
              host.port = sshPort;
              guest.port = 22;
            }
          ];
        };

        users.users.cell = {
          isNormalUser = true;
          uid = 1000;
          extraGroups = [ "kvm" ];
          linger = true;
          openssh.authorizedKeys.keys = [ sshPublicKey ];
        };
        services.openssh = {
          enable = true;
          settings = {
            PasswordAuthentication = false;
            KbdInteractiveAuthentication = false;
            PermitRootLogin = "no";
          };
        };
      };
  };
in
machine.config.system.build.vm
