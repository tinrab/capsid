# SSH acceptance on an isolated Linux VM

The schema-25 native archive passes the complete installed-node SSH workflow
between the host client and a QEMU Linux VM. The machines have separate kernels,
boot identities, machine identities, filesystems, and loopback networks. They
share one physical computer. This verifies a virtual server with nested KVM;
it is not a test across independently powered physical hosts or a WAN.

The VM uses the [locked NixOS configuration](../experiments/remote-node-vm.nix).
It has two CPUs, 4 GiB RAM, an 8 GiB writable disk, and its own immutable OS store
image. Host directory sharing is disabled. Readback from the running guest
confirms that neither 9p nor virtiofs is mounted and the host checkout is absent.
QMP confirms hardware KVM acceleration; the guest successfully creates KVM VMs
and runs the packaged Firecracker workloads. This configuration targets the
tested Intel host with nested virtualization enabled.

The client runs inside a temporary mount namespace with `/dev/kvm` replaced by
`/dev/null`. A KVM ioctl fails with `ENOTTY` before the workflow starts. Its PATH
contains the extracted static CLI and system SSH, with no local VM tools. The
node has a real systemd user manager and lingering enabled for its dedicated
`cell` user. Only SSH port 22222 is forwarded from host loopback to the VM.

## Results

The archive is `.artifacts/recovery-authority-ready/cell-linux-amd64.tar.gz`,
SHA-256 `dbbe7fb241571867a25a3bee00ab2f51e1a5525b3f290704a4e60e639ae617d2`.
The actual client and node executable SHA-256 is
`5a2861cf319b76fb0ecfda870dda7b80ab770c2f9f6a2bb4af96bacfd9672bc3`.

All nine checks pass:

- Distinct machine identities, nested KVM, Python, and user-manager preflight.
- Client inputs absent on the server and no client VM tools.
- Archive transfer, verified bootstrap, and real service activation over SSH.
- OCI and TOML transfer as bytes, with publication on server loopback.
- Remote exec, logs, and binary file copy.
- Three client-forward interruption rounds with independent loopback addresses.
- SSH transport loss with the original server execution and deployment receipt
  preserved.
- Controller restart with the same application VM and publisher.
- Update, pinned rollback, stop/start, and removal.

In the recorded run, the server published on its loopback port 48467. A separate
HTTP guard occupied client loopback port 48467 and returned different bytes.
The explicit client forward used port 39161 and returned the server application.
No host publication forwarding was configured in QEMU.

All 92 recorded client SSH process identities ended. The server removed its
owned service and test tree, then independently confirmed that all 13 recorded
node process identities ended. A subsequent SSH readback confirms their recorded
start times no longer match any process. The long final-session logout check is
not exercised; the report retains `last_session_logout_exercised: false`.

Evidence under `.artifacts/recovery-authority-ready`:

| Artifact                                          | Contents                                                                      |
| ------------------------------------------------- | ----------------------------------------------------------------------------- |
| `remote-vm/report.json`                           | Nine checks, real-machine flag, executable identities, addresses, and cleanup |
| `remote-vm/driver.py`, `remote-vm/probe.py`       | Exact workflow and server code used                                           |
| `remote-client-sandbox.json`, `client-wrapper.py` | Client KVM denial and namespace wrapper                                       |
| `vm-qmp.json`                                     | QEMU hardware acceleration readback                                           |
| `vm-identity.json`                                | Guest identity, absence of host shares, and process cleanup readback          |
| `vm-build.log`, `vm-console.log`                  | Isolated OS build and boot evidence                                           |

## Repeat the workflow

Build the VM with a public key whose private key remains on the client:

```sh
nix-build experiments/remote-node-vm.nix --no-out-link \
  --argstr sshPublicKey "$(cat /path/to/client-key.pub)" \
  --arg sshPort 22222
```

Run the resulting `bin/run-cell-qualification-node-vm` in a private working
directory, with `NIX_DISK_IMAGE` set to an owned image path. The runner builds a
private store image and boots its own Linux kernel. Configure a dedicated SSH
alias with the generated key, pinned host key, user `cell`, and forwarded port.
Then run the existing production acceptance mode:

```sh
uv run python scripts/test_remote_install.py \
  --archive .artifacts/recovery-authority-ready/cell-linux-amd64.tar.gz \
  --endpoint ssh://cell-qualified-vm --ssh-config /path/to/ssh-config \
  --report-dir /var/tmp/cell-remote-node-evidence
```

The extra client namespace wrapper is retained with this run's evidence. The
test rejects matching client/server boot or machine identities before server
mutation. The older same-kernel fixture keeps its separate scope and reports.
