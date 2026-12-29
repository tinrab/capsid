# A disposable NixOS VM where Capsid's suites run as root: jailed Firecracker
# (nested KVM), gVisor with the host's `runsc`, Docker, and host networking
# changes, none of which touch the development machine.
#
# The repository and a results directory are shared from the host at runtime
# (`CAPSID_REPO`, `CAPSID_RESULTS`), and the host's Nix store is mounted read-only,
# so binaries built on the host run unchanged. `scripts/vm.py` drives it.
{
  pkgs,
  modulesPath,
  firecracker,
  guest,
  ...
}:
{
  imports = [ (modulesPath + "/virtualisation/qemu-vm.nix") ];

  system.stateVersion = "26.05";
  boot.supportedFilesystems = [ "xfs" ];
  networking.hostName = "capsid-test";

  virtualisation = {
    memorySize = 16384;
    cores = 8;
    diskSize = 40960;
    # The suites keep their state in /var/tmp, on XFS, since a save of a
    # sandbox copies its disks by reflink, which ext4 lacks.
    emptyDiskImages = [ 40960 ];
    fileSystems."/var/tmp" = {
      device = "/dev/vdb";
      fsType = "xfs";
      autoFormat = true;
    };
    graphics = false;
    # Firecracker inside the VM needs the host's VMX.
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
    docker.enable = true;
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
    iproute2
    iptables
    nftables
    conntrack-tools
    dnsmasq
    passt
    bird2
    keepalived
    e2fsprogs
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
    # The TypeScript SDK's suite and the scripts suite's typed example.
    nodejs_24
  ];

  environment.variables = {
    UV_CACHE_DIR = "/var/cache/uv";
    # The same pinned guest inputs as the development shell.
    CAPSID_GUEST_KERNEL = guest.kernel;
    CAPSID_GUEST_BUSYBOX = guest.busybox;
    CAPSID_GUEST_UMOCI = guest.umoci;
    CAPSID_GUEST_MKE2FS = guest.mke2fs;
    CAPSID_GUEST_SSHFS = guest.sshfs;
    CAPSID_GUEST_BUILDKIT = guest.buildkit;
    CAPSID_GUEST_RUNC = guest.runc;
    CAPSID_GUEST_CACERT = guest.cacert;
  };
}
