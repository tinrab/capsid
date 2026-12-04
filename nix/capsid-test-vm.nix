# A disposable NixOS VM where Capsid's suites run as root: jailed Firecracker
# (nested KVM), Docker with gVisor configured as Capsid needs, and host
# networking changes, none of which touch the development machine.
#
# The repository and a results directory are shared from the host at runtime
# (`CAPSID_REPO`, `CAPSID_RESULTS`), and the host's Nix store is mounted read-only,
# so binaries built on the host run unchanged. `scripts/vm.py` drives it.
{
  pkgs,
  lib,
  modulesPath,
  firecracker,
  guest,
  ...
}:
let
  gvisorArguments = [
    "--host-uds=all"
    "--overlay2=none"
  ];
in
{
  imports = [ (modulesPath + "/virtualisation/qemu-vm.nix") ];

  system.stateVersion = "26.05";
  networking.hostName = "capsid-test";

  virtualisation = {
    memorySize = 16384;
    cores = 8;
    diskSize = 40960;
    graphics = false;
    # Firecracker and runsc-kvm inside the VM need the host's VMX.
    qemu.options = [ "-cpu host,+invtsc,migratable=off" ];
    forwardPorts = [
      {
        from = "host";
        host.address = "127.0.0.1";
        host.port = 2222;
        guest.port = 22;
      }
    ];
    sharedDirectories = {
      work = {
        source = ''"''${CAPSID_REPO:?set CAPSID_REPO to the repository}"'';
        target = "/work";
      };
      results = {
        source = ''"''${CAPSID_RESULTS:?set CAPSID_RESULTS to a results directory}"'';
        target = "/results";
        writable = true;
      };
    };
    docker = {
      enable = true;
      daemon.settings.runtimes = {
        runsc = {
          path = lib.getExe' pkgs.gvisor "runsc";
          runtimeArgs = gvisorArguments;
        };
        runsc-kvm = {
          path = lib.getExe' pkgs.gvisor "runsc";
          runtimeArgs = [ "--platform=kvm" ] ++ gvisorArguments;
        };
      };
    };
  };

  boot.kernelModules = [ "kvm-intel" ];

  services.openssh = {
    enable = true;
    settings = {
      PermitRootLogin = "prohibit-password";
      PasswordAuthentication = false;
      # The key file lives on the host share, owned by the host user.
      StrictModes = false;
    };
    authorizedKeysFiles = [ "/results/ssh/authorized_keys" ];
  };

  # Capsid installs its own nftables rules; a VM-wide firewall would only get in
  # the way of the suites.
  networking.firewall.enable = false;

  environment.systemPackages = with pkgs; [
    firecracker
    gvisor
    iproute2
    iptables
    nftables
    conntrack-tools
    dnsmasq
    slirp4netns
    tcpdump
    e2fsprogs
    squashfsTools
    cpio
    util-linux
    curl
    jq
    socat
    git
    just
    openssh
    openssl
    python3
    uv
  ];

  environment.variables = {
    UV_CACHE_DIR = "/var/cache/uv";
    # The same pinned guest inputs as the development shell.
    CAPSID_GUEST_KERNEL = guest.kernel;
    CAPSID_GUEST_BUSYBOX = guest.busybox;
    CAPSID_GUEST_UMOCI = guest.umoci;
    CAPSID_GUEST_MKE2FS = guest.mke2fs;
  };
}
