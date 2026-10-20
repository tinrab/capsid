# Cold restore into a fresh installation

The native archive passes eleven checks restoring a quiescent standalone node
into a fresh systemd installation on another Linux kernel. The target uses a
new state path and installation prefix. Its running controller executable is
verified through `/proc` against the selected versioned release directory.

The source is an extracted standalone package, not an existing installation
with multiple retained releases. This exercise qualifies installing one exact
archive around restored state. It does not migrate an old installation's
configuration or release history.

## Evidence

The final run is `.artifacts/installed-state-restore/native/report.json`.
The archive SHA-256 is
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
The driver and target helper are frozen beside that report.

The source uses the host kernel and filesystem. The target is an isolated
NixOS QEMU VM with nested KVM, its own ext4 writable filesystem, and no host
filesystem shares. Both kernels run on one physical computer. The run uses
the diagnostic unjailed mode.

The checks establish:

- Distinct kernel identities and absent source paths on the target.
- Refusal to export while source execution survives controller termination.
- Quiescent ownership and a durable source fence before export.
- Receiver SIGKILL leaving the target fence and lock intact.
- Repeated transfer preserving all 74 snapshot file hashes and permissions,
  plus the target daemon-lock inode.
- Fresh installation of the exact transferred archive, followed by activation
  through its generated runtime user unit and versioned executable.
- Original stopped instance, volume, and operation receipt identities.
- Explicit start into a new attempt with private and named-volume data intact;
  request replay preserves that attempt.
- Target operation with the original source root absent.
- Target writes leaving the fenced source snapshot unchanged.
- Confirmed termination and removal of both nodes and owned transports.

The archive is included in the snapshot so the target installer can verify its
SHA-256. Generated installation state lives under the excluded
`.restore-control` directory. The installer first stages the release while the
recovery fence remains present. Activation follows content and passive ownership
verification. The generated configuration selects the restored state and socket
paths. No database or accepted history is rewritten to substitute paths.

An independent SSH readback finds no surviving recorded target processes,
restore directories, units, or host filesystem shares. The outer VM then exits;
its disk, temporary store image, and SSH key are removed. The source's thirteen
recorded process identities also end. Three target identities and the interrupted
receiver are covered by target cleanup.

The first trial activated the installation successfully but failed in the test
harness because it treated the installer's structured active-release record as
a string. That evidence is retained under `before-active-record-parser`.
The corrected driver reads the record's `release` field. Both trials cleaned up;
only the final run supplies the eleven passing checks.

Run `.artifacts/installed-state-restore/audit.py` to verify the retained evidence
and source hashes. Runtime Rust and Cargo inputs are unchanged from the release
that passed 406 workspace tests, one existing ignored test, and Clippy with
warnings denied. This change adds test-driver coverage and documentation.

## Limits

This requires a quiescent, fenced source and manual target activation. It does
not establish recovery from an unreachable source with uncertain execution,
arbitrary installed release histories, cluster endpoint relocation, external
credential consumers, or independent physical-host failure. Physical-host
qualification is deferred at the user's request.
