"""Ubuntu 24.04 hosts under QEMU, for suites that install Capsid the way an
operator does. Each has a login over SSH from this machine and an address on a
network that only the hosts share."""

import functools
import http.server
import os
import shutil
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path

from certificate_fixture import ssh_key
from repository import REPO

# Starting values: a controller, its worker, and a builder VM fit in them.
MEMORY_MIB = 3072
CPUS = 2
DISK = "40G"
BOOT_SECONDS = 600
PORT = 2310
SUBNET = "10.77.0"

USER_DATA = """#cloud-config
users:
  - name: ubuntu
    sudo: ALL=(ALL) NOPASSWD:ALL
    shell: /bin/bash
    ssh_authorized_keys:
      - {key}
ssh_pwauth: false
write_files:
  - path: /etc/netplan/60-cluster.yaml
    permissions: "0600"
    content: |
      network:
        version: 2
        ethernets:
          cluster:
            match: {{macaddress: "{mac}"}}
            addresses: ["{address}/24"]
runcmd:
  - [netplan, apply]
"""


def missing(count):
    """What this machine lacks to run `count` hosts, or None."""
    for name in ("qemu-system-x86_64", "qemu-img", "ssh", "ssh-keygen", "nix"):
        if shutil.which(name) is None:
            return f"missing {name}"
    if not os.access("/dev/kvm", os.R_OK | os.W_OK):
        return "the current identity cannot open /dev/kvm"
    nested = [
        Path(f"/sys/module/{module}/parameters/nested")
        for module in ("kvm_intel", "kvm_amd")
    ]
    if not any(p.exists() and p.read_text().strip() in ("Y", "1") for p in nested):
        return "the hosts need nested KVM"
    fields = dict(
        line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines()
    )
    available = int(fields["MemAvailable"].split()[0]) // 1024
    if available < count * MEMORY_MIB:
        return f"{count} hosts need {count * MEMORY_MIB} MiB of memory, and {available} are free"
    try:
        socket.create_connection(("archive.ubuntu.com", 80), timeout=10).close()
    except OSError:
        return "the hosts install packages, and archive.ubuntu.com doesn't answer"
    return None


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


class Host:
    """One VM, reachable as `name` through `config`."""

    def __init__(self, hosts, index):
        self.hosts = hosts
        self.name = f"h{index}"
        self.port = PORT + index
        self.address = f"{SUBNET}.{10 + index}"
        self.mac = f"52:54:00:77:00:{index:02x}"
        self.process = None

    def boot(self):
        seed = self.hosts.seeds / self.name
        seed.mkdir()
        key = self.hosts.key.with_suffix(".pub").read_text().strip()
        (seed / "user-data").write_text(
            USER_DATA.format(key=key, mac=self.mac, address=self.address)
        )
        (seed / "meta-data").write_text(
            f"instance-id: {self.name}\nlocal-hostname: {self.name}\n"
        )
        (seed / "vendor-data").write_text("")
        disk = self.hosts.root / f"{self.name}.qcow2"
        subprocess.run(
            ["qemu-img", "create", "-q", "-f", "qcow2", "-F", "qcow2"]
            + ["-b", str(self.hosts.image), str(disk), DISK],
            check=True,
        )
        self.power_on()

    def power_on(self):
        disk = self.hosts.root / f"{self.name}.qcow2"
        seed_url = f"http://10.0.2.2:{self.hosts.seed_port}/{self.name}/"
        self.process = subprocess.Popen(
            ["qemu-system-x86_64", "-machine", "q35,accel=kvm", "-cpu", "host"]
            + ["-smp", str(CPUS), "-m", str(MEMORY_MIB), "-display", "none"]
            + ["-monitor", "none", "-parallel", "none"]
            + ["-serial", f"file:{self.hosts.directory / (self.name + '-console.log')}"]
            + ["-drive", f"file={disk},if=virtio,cache=unsafe"]
            + ["-netdev", f"user,id=up,hostfwd=tcp:127.0.0.1:{self.port}-:22"]
            + ["-device", "virtio-net-pci,netdev=up"]
            + ["-netdev", f"socket,id=lan,mcast={self.hosts.multicast}"]
            + ["-device", f"virtio-net-pci,netdev=lan,mac={self.mac}"]
            + ["-smbios", f"type=1,serial=ds=nocloud;s={seed_url}"],
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )

    def ssh(self, command, check=True, timeout=600, **options):
        """Run a shell command as the login, which `sudo` makes root."""
        done = subprocess.run(
            ["ssh", "-F", str(self.hosts.config), self.name, command],
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout,
            **options,
        )
        with (self.hosts.directory / f"{self.name}-commands.log").open("a") as log:
            log.write(f"$ {command}\n{done.stdout}{done.stderr}")
        if check and done.returncode != 0:
            raise RuntimeError(
                f"{self.name}: {command} exited with {done.returncode}: {done.stderr}"
            )
        return done

    def boot_id(self):
        """What tells one boot from another, or None while there is no login."""
        done = self.ssh("cat /proc/sys/kernel/random/boot_id", check=False)
        return done.stdout.strip() or None

    def collect(self):
        """Keep the daemons' journals of this host."""
        journal = self.ssh(
            "sudo journalctl --no-pager -u 'capsid*' -o short-precise", check=False
        )
        (self.hosts.directory / f"{self.name}-journal.log").write_text(journal.stdout)

    def wait(self):
        deadline = time.monotonic() + BOOT_SECONDS
        ready = f"cloud-init status --wait >/dev/null; ip -br address | grep -q {self.address}/"
        while self.ssh(ready, check=False).returncode != 0:
            if self.process.poll() is not None:
                raise RuntimeError(f"{self.name} exited; see its console log")
            if time.monotonic() > deadline:
                raise RuntimeError(f"{self.name} did not boot; see its console log")
            time.sleep(5)

    def stop(self):
        """Cut the power."""
        if self.process is not None and self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGKILL)
            self.process.wait()


class Hosts:
    """Boots `count` hosts with their disks in `root` and their console logs in
    `directory`."""

    def __init__(self, root, directory, count):
        self.root = root
        self.directory = directory
        self.image = Path(
            subprocess.run(
                ["nix", "build", f"{REPO}#ubuntu-image", "--no-link"]
                + ["--print-out-paths"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
        )
        self.key = root / "id"
        ssh_key(self.key)
        self.seeds = root / "seeds"
        self.seeds.mkdir()
        handler = functools.partial(Quiet, directory=str(self.seeds))
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.seed_port = self.server.server_address[1]
        # A group and port of this run, on the loopback of this machine only.
        self.multicast = f"230.77.0.1:{self.seed_port},localaddr=127.0.0.1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.all = [Host(self, index) for index in range(1, count + 1)]
        self.config = root / "ssh_config"
        self.config.write_text(
            "".join(
                f"Host {host.name}\n  HostName 127.0.0.1\n  Port {host.port}\n"
                f"  User ubuntu\n  IdentityFile {self.key}\n  IdentitiesOnly yes\n"
                f"  UserKnownHostsFile {root / 'known_hosts'}\n"
                f"  StrictHostKeyChecking accept-new\n  LogLevel ERROR\n"
                for host in self.all
            )
        )

    def boot(self):
        for host in self.all:
            host.boot()
        for host in self.all:
            host.wait()

    def collect(self):
        for host in self.all:
            host.collect()

    def stop(self):
        for host in self.all:
            host.stop()
        self.server.shutdown()
