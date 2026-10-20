# Managed secret implementation status

Managed application secrets are implemented for source-built diagnostic local
and enrolled-worker runtimes. [Management commands](../docs/secrets.md), encrypted
persistence, and explicit daemon key configuration are implemented.
Local run and workload inputs now retain immutable environment references, and
the diagnostic direct supervisor injects values after guest readiness. Enrolled
workers now fetch values over mTLS without journaling them. The source installer
accepts an explicit external controller key path. Jailed-service delivery,
controller key reconfiguration, and a new qualified installed archive remain
unfinished. Manual encrypted-record and separate-key restoration now has
functional RAM-backed acceptance; physical backup durability remains unqualified.
Ordinary environment variables retain their existing behavior and persistence.

The controller store now persists encrypted secret revisions and metadata-only
receipts in schema 36. Initial creation requires an unused name. Updates require
the exact current reference; they retain the secret identity, increment its
revision, and preserve previous values. Replaying an accepted request compares
its original input by decrypting the retained revision and returns its original
metadata. It cannot move the current name back to an older revision. No plaintext
hash is stored for replay comparison. A key-check envelope binds the catalogue
to its host key and controller authority, preventing a different key from
creating a mixed-key catalogue under a new name.

These tables participate in the existing accepted-history transactions. A
failed receipt write rolls back the key binding, catalogue, revision, and
receipt together. Tests recover the values and request identities after the
controller projection is deleted and rebuilt from accepted history. A schema-35
history fixture migrates with its existing instance intact, and schema-35
readers refuse the resulting database. This is source-level migration evidence;
no new portable archive or installed upgrade has been qualified.

The first implementation unit is [the encryption module](../cell/src/secrets.rs).
It uses the existing AWS-LC dependency with AES-256-GCM and the library's
[randomized nonce API](https://docs.rs/aws-lc-rs/1.18.2/aws_lc_rs/aead/struct.RandomizedNonceKey.html).
Each envelope authenticates a stable authority UUID, immutable secret UUID,
nonzero revision, and format header. The caller must supply that expected
identity independently when decrypting. Values are bounded to 64 KiB. Temporary
plaintext uses zeroing storage, and debug formatting redacts keys and values.
These measures do not prevent a caller from copying or logging exposed bytes.

Key loading reads exactly 32 raw bytes from an explicitly selected file. It
refuses missing or malformed keys without creating or replacing them. The final
parent directory and key must be owned by the daemon's effective UID. The
directory must prohibit group and other writes; the key must prohibit group
and other access. Final symlinks, hard-linked keys, and special files are
rejected. The key is opened relative to the checked directory descriptor;
nonblocking open prevents waiting on a substituted FIFO. Ancestors of the
operator-selected parent path must be trusted.

Fifteen module tests cover independent key reload, changes to every
envelope byte, wrong authority/secret/revision/key, random nonce generation,
empty and maximum binary values, size bounds, redacted diagnostics, key-file
permissions and links, missing/truncated/oversize keys, FIFO rejection, explicit
no-replace key generation, reference parsing, and exact bounded input.

The repeatable check uses RAM-backed scratch storage, cached dependency
artifacts, and the host Rust toolchain:

```sh
python3 .artifacts/secret-ssh/check-library.py
python3 .artifacts/secret-ssh/check.py
python3 .artifacts/secret-ssh/audit.py
```

Current library and SSH evidence is in `.artifacts/secret-ssh/`; the preceding
declarative workflow evidence is in `.artifacts/secret-workloads/`.
The library and native drivers write distinct reports so concurrent checks cannot
replace each other's evidence. Earlier delivery-stage logs and fingerprints are
in `.artifacts/remote-secret-binding/`; service-key and restore stages are in
`.artifacts/secret-service/` and `.artifacts/secret-restore/`. Those reports and
their audits pin their recorded source revisions. The current worker includes
the unavailable-key preparation fix and environment-selected SSH scratch
described below; historical fingerprints
do not assert qualification of this later full source tree.
The preceding local delivery evidence is retained in `.artifacts/secret-binding/`.
The earlier checked-resolver stage is retained under `.artifacts/secrets-launch/`.
The preceding management stage is retained under `.artifacts/secrets-management/`. Earlier
foundation and catalogue evidence is retained under `.artifacts/secrets-foundation/`
and `.artifacts/secrets-catalog/`. These checks do not establish a full workspace
test run, packaged release, or physical backup durability. Existing
qualified archives do not contain this implementation.

Controller-store and library checks use two distinct RAM-backed filesystems to
preserve the existing cross-filesystem artifact-copy regression.

The library report records the current sources, cached dependencies, exact test
result, and scratch cleanup. All 368 `cell` library tests pass, including
secret request ownership, acknowledged command scope, capability selection,
bounded response validation, pending preparation without a key, cleanup without a key, and the schema-35 migration
test. One existing native-VM test remains ignored. Library and CLI Clippy pass
with warnings denied.
The first attempt placed both artifact-copy paths on the
same tmpfs and failed that test's different-device assertion. The retained
`before-distinct-ram-filesystems.log` records that fixture error. This does not
qualify physical storage durability or lift the storage-qualification deferral.

## Management CLI and API

The CLI builds against the current library and drives a real daemon over a Unix
socket. Ten checks cover explicit local key generation, refusal of replacement
and context ambiguity, metadata access without a key, creation and replay,
compare-and-set updates, malformed headers and media types, missing names,
exact 64 KiB binary input, oversize input rejection, daemon restart, and invalid
or state-local key refusal. A test-only offline verifier decrypts the values
written by the CLI and compares their exact bytes with the supplied input.
The public API exposes no plaintext read operation.

The daemon validates the key at startup and refuses keys within its canonical
state directory. Request bodies carry raw bytes; request IDs and expected
references are metadata headers. Values never enter URLs, CLI arguments, or
JSON request records. Queue-owned input uses zeroing storage. HTTP transport
buffers and caller copies are not covered by a promise to erase all process
memory. Management responses contain only metadata, and the tested error paths
do not echo the supplied values.

The run scans actual controller, worker, accepted-history, and daemon log files
for fixture plaintext and host-key bytes. All owned daemon processes end, and
the temporary CLI, keys, databases, and build output are removed. This covers
the original local management stage. SSH transport, installed-service
archive qualification, key rotation, and deletion remain unfinished. Local guest
delivery now has its own evidence below.

## Checked launch environment resolution

`ControllerStore::resolve_secret_environment` now resolves immutable selections
into a temporary `LaunchEnvironment`. This type has no serialization or clone
implementation, redacts debug output, and zeroes its owned values on drop.
It never writes resolved values into the retained instance configuration.
Callers must separately verify guest readiness and bind delivery to the assigned
worker, supervisor, and attempt. The resolver performs no such authorization.

Resolution rejects secret/ordinary name collisions, unavailable keys or
revisions, invalid reference identities, and combined environments above 128
entries. Environment values must be UTF-8, contain no NUL, and fit the existing
4096-byte per-value guest limit. A management secret can contain larger or
binary data; that does not make it suitable for an environment variable.
The resolver validates the complete command and process settings, then encodes
the actual guest launch frame to check the 64 KiB wire limit, including JSON
escape expansion. Any failure returns no environment. Empty binding sets do
not require a configured key.

Six new tests cover pinned old revisions after updates, preserved ordinary
input, redacted diagnostics, missing keys/revisions, collisions, invalid values,
entry counts, JSON expansion, and invalid commands or process settings. They
also check that resolution adds no receipts or plaintext to persisted records.
The resolver-stage CLI run retains the ten management checks and adds an offline check
that resolves a value written through the real CLI, preserving its exact bytes
and the ordinary environment. All eleven checks pass, and all seven test daemon
processes end. That preceding stage is not a guest-boot or injection test.

## Local binding and post-boot injection

Run requests, resolved instances, and workload templates retain
`secret_environment` maps containing immutable IDs and revisions. Explicit
ordinary overrides cannot collide with bindings. Image defaults for a bound
name are removed before committing the ordinary environment. The controller
checks revision availability and environment suitability before new acquisition.
The existing creation receipt compares the binding map on replay.

Immediately before supervisor bootstrap, the controller verifies that the
instance, specification, attempt, local assignment, and running intent are still
accepted. It resolves values before writing the external-spawn authorization,
then passes a bounded frame through an anonymous Unix socket inherited as the
child's stdin. No named socket, host path, key, plaintext argument, or host
environment variable carries the values. The receiver verifies the instance,
attempt, ordinary values, and exact binding-name set and rejects trailing data.
Application management boots do not receive the application secret handoff.

The supervisor holds the temporary environment during preparation and sends it
to the guest only after observing `Ready`. It drops the environment after the
launch is confirmed. Losing the controller after handoff does not cancel the
accepted boot or require another key lookup. The worker journal is now format
23, fencing older executables that do not understand these semantics; the
controller stays at the unreleased format 36. Jailed-service delivery still
rejects bindings. Remote delivery is described below.

The preceding local source run passes sixteen integration checks. A real Firecracker
guest is paused after reaching `Ready`, before injection. Its supervisor has an
anonymous stdin socket and the VMM has a recorded live process identity. The
controller is killed, the pause is released, and the application starts with
the correct secret. A new controller adopts the same VMM. Updating the secret,
replaying creation, and explicitly starting a new attempt preserve the original
pinned value. The application writes a digest for comparison rather than the
secret itself. Guest data used as a restart witness is explicitly synced.

Three live scans cover the ready guest, the running application after controller
loss, and the restarted attempt. They find no fixture plaintext or host-key
bytes in owned state/log files or supervisor and VMM arguments and environment.
All eight controller subprocesses end, the six observed guest/helper/controller
identities end, and the separate interrupted creation CLI is reaped. These
counts overlap. RAM-backed keys, images, state, and build output are removed.
This qualifies functional local diagnostic delivery, not physical storage
durability, host containment, an installed upgrade, or a portable archive.

Two fixture failures are retained and excluded from the passing count. The
first used default public egress and was refused for missing host capabilities;
the corrected workload selects `--egress none`. The second synchronously waited
for `run -d` while holding its readiness checkpoint; the fixture now starts that
CLI asynchronously and reaps its expected connection-loss result. Their owned
resources were cleaned up.

## Enrolled worker delivery

The controller serves `POST /worker/v1/secret-environment` through its existing
single owner. The endpoint requires a worker certificate, current controller
epoch and agent session, and a fresh capability report. Before decrypting,
it checks the authoritative instance's assigned worker, running intent,
attempt, nonempty bindings, current command, and durable command acknowledgement.
The request cannot select arbitrary secret names or references.

The worker runtime fetches values on its reconciliation thread, independently
of heartbeats. Each fetch has a two-second timeout and a shared retry delay.
It checks the accepted local command before and after the response, validates
the bounded environment against the retained specification, and discards the
result if its session changed. Responses remain temporary; command delivery,
outbox messages, and worker records contain references. The controller host key
is never provisioned to workers. Workers without capability version 1 are
excluded from secret workload placement and rejected for direct secret runs.

An unavailable delivery leaves a never-launched attempt pending and publishes a
fixed diagnostic in worker status. Reconnection resumes that attempt. Stopping
an unclaimed attempt can bootstrap cleanup without fetching values because the
supervisor checks the durable stop file before reading launch input.

The current acceptance run passes sixteen checks, including the ten management
and resolver checks. It enrolls two actual worker identities on one kernel and
uses real mTLS, artifact transfer, Firecracker, and KVM. Negative requests cover
missing credentials, a proxy certificate, another worker, wrong instance,
attempt or command, and changed node, agent generation or controller epoch.
An authorized response contains the exact selected value.

The guest reaches `Ready` before injection. Killing the controller at that point
still permits launch through the already authorized private handoff; controller
recovery retains the same VMM. Updating the catalogue and explicitly restarting
creates a different attempt with the original pinned value. A boot counter
proves that the new application ran rather than merely reading its previous
digest. A second interrupted launch stays pending without `launch.intent`
while the controller is unavailable, then resumes the same attempt after
reconnection. The already running application survives that outage.

Four live scans cover pre-injection readiness, controller recovery, pinned
restart, and resumed pending launch. They inspect owned controller/worker files
and live supervisor/VMM arguments and environments for fixture values and host
key bytes. Owned processes end and RAM-backed build, keys, state, and disk images
are removed. The verification does not qualify separate machines, physical
storage durability, installed services, or a portable release archive.

Preliminary remote reports are retained under
`.artifacts/remote-secret-binding/before-restart-boot-witness/` and
`before-final-source-freeze/`. They are excluded from the current source audit.
The cleanup regression initially assumed `/bin/true` existed on this Nix host;
`before-portable-cleanup-probe/tests.log` retains that fixture failure. The test
now creates its own private executable. Final checks pin the exact source and
remote driver before building and reject source changes during the run.
The retained `before-pending-diagnostic-priority/guest-report.json` records a
recovery-check failure that exposed a general connection error masking the
pending secret-delivery diagnostic. The agent now prioritizes that actionable
reason in both heartbeat reports and local status. The failed run's owned
processes were stopped; it is excluded from passing evidence.

## Service key configuration

The source installer accepts `--secret-key-file` for new controller services.
It canonicalizes the path and checks an owned parent directory without group
or other write permission. The final key must be an owned private regular file,
exactly 32 bytes, with one link. Final symlinks, shared keys, missing files,
FIFOs, and keys beneath state or installation directories are refused.
Validation opens descriptors to check metadata but never reads or copies key
bytes. The service command and installation record retain only the path.

`cell version --json` declares `managed_secret_service_version = 1`.
The packager derives its manifest field from the selected executable, using
version 0 when absent. The verifier refuses unknown values and booleans.
A selected key requires manifest version 1; refusal occurs before installation
selection, unit publication, and state creation. Ordinary keyless installation
remains compatible with existing releases. Worker key options are refused.
Service readiness also requires the controller to report a configured key.

The key path is an immutable part of installation configuration. Upgrades and
retries must repeat it. Adding, omitting, or changing it on an existing service
is refused; controller key reconfiguration and rotation remain open.

The repeatable source checks are:

```sh
python3 scripts/test_secret_install.py
python3 .artifacts/secret-service/check.py
python3 .artifacts/secret-service/boundaries.py
```

Ten checks include a real generated systemd user service with the current CLI.
Its key directory contains quotes, dollar, and percent characters; the actual
daemon arguments exactly match the selected path. After service restart,
replaying a secret write decrypts the original accepted revision and preserves
its reference. A conflicting replay fails. State, files, logs, readable process
metadata, and the manager's environment and command configuration contain no
fixture plaintext or host-key bytes. The host denies reading this manager-owned
process's `/proc/PID/environ`; that field is explicitly recorded as uninspected.
Both service process identities end and the temporary runtime unit is removed.
The initial visibility failure is retained under
`.artifacts/secret-service/before-systemd-proc-visibility/`.

Five further checks exercise the source installer with actual legacy static
binaries in a reduced RAM-backed archive fixture. They verify manifest handling,
key-option parsing and quoting, worker-role refusal, unchanged existing selection
on configuration mismatch, and unsupported-release refusal before selection or
state creation. This reduced fixture omits guest assets and never activates a
service; it is not a qualified portable archive. Nine existing read-only SQLite
format checks also pass. CLI Clippy and Python lint pass.

The generated service uses a small fixture launcher to execute the source CLI,
not a newly built portable package. All RAM-backed build output, state, keys,
and reduced archives are removed. New archive, installed-upgrade, physical-host,
and physical-storage qualification remain deferred.

## Encrypted catalogue and key restoration

Nine functional checks exercise the manual cold backup procedure with the real
CLI and daemon. They copy all 16 regular-file state entries while holding the
source lock and preserve every hash and mode in a private snapshot. The key is
copied separately into a protected directory on the other RAM-backed filesystem.
This is separation of copies for the test, not an independent durable failure
domain. The source later accepts revision 3; restoration intentionally returns
the snapshot's revision 2 and original immutable revision 1.

The source is fenced before its original key is deleted. Restoration at new
absolute state and key paths creates the target lock and recovery fence first,
preserves the lock inode, and checks copied file identities. A test-only offline
helper authenticates the key and compares decrypted values with exact stdin
bytes without printing them. Both original revisions and a 64 KiB binary value
match; the later source-only revision is unavailable. A fenced target refuses
daemon startup.

Missing keys, an explicitly regenerated key, and unsafe key permissions are
refused without replacing encrypted records or replay receipts. Keyless
metadata inspection succeeds but secret writes fail. With the restored key,
original creation, update, and binary write requests return their original
references, while conflicting replay fails and the current head stays at
revision 2. Deleting the controller projection then rebuilds all encrypted
values, key binding, and receipts from accepted history.

A real Firecracker/KVM guest subsequently launches with restored revision 1 and
writes its expected digest. Source, snapshot, target, and daemon-log scans find
no fixture plaintext or host-key bytes. The VMM and supervisor process metadata
also exclude host-key bytes. The source remains fenced. All eleven daemon
subprocesses end; all six observed daemon/helper/supervisor/VMM identities end.
Those counts overlap. RAM-backed state, key copies, images, and compiler output
are removed.

Repeat the functional check and retained-evidence audit with:

```sh
python3 .artifacts/secret-restore/check.py
```

The public operator contract is in [backup and restoration](../docs/backup.md#back-up-managed-encryption-keys).
The offline comparison helper is a test artifact, not a public secret read API.
No existing guest was present in the copied snapshot; the guest is created
after restoration. This run does not qualify existing-guest disk restoration,
an installed archive, another host, or physical-storage durability.

## Declarative workloads and unavailable keys

The current source passes eight live workflow checks using the actual CLI,
OCI conversion guest, local application VMs, and two enrolled workers with real
mTLS image transfer. All state, assets, and compiler output are in private RAM
storage. The trusted guest bundle comes from the retained quiet-supervisor
archive; no guest or portable release is rebuilt.

Invalid declarations referencing an unavailable secret, a NUL-containing value,
an oversized environment value, or an ordinary-name collision are refused
before a workload or image acquisition is created. A valid declaration replaces
the image's nonsecret `TOKEN` default, preserves an ordinary override, and
launches with the selected immutable value. Reapply after a catalogue update
retains that value. Reusing its request ID with a different reference conflicts;
an explicit new deployment changes the revision, and rollback restores the
original pinned value. The fixture waits for old execution retirement before
requesting another rollout.

The new worker regression exposed a local lifecycle bug: secret resolution's
`StoreError::Busy` became a generic I/O error, so an unavailable key could
terminally fail an accepted launch. Local resolution now preserves `WouldBlock`.
A never-launched attempt remains pending at preparation, without `launch.intent`
or a child process. Repeated polls do not republish the same observation. Stop
still completes without a key. The retained failing regression is under
`.artifacts/secret-workloads/before-key-wait-fix/`.

After a keyless controller accepts scaling of an existing local declaration,
restoring its configured key and restarting the controller resumes the same
instance and attempt. Two cluster replicas likewise wait without a key and
resume their original attempts on distinct workers. They receive the original
pinned revision even though the catalogue head has advanced. CLI inspections
contain no fixture values. Declarations, controller/worker state, image-builder
state, and logs contain no fixture values or host-key bytes.

All five controller subprocesses and both worker agents end normally. All 36
observed controller, agent, builder/helper, supervisor, and VMM identities end;
these counts overlap. RAM-backed state, keys, assets, disk images, and build
output are removed. Library and CLI Clippy and Python lint pass. The initial
fixture attempts are retained under `before-replica-fixture-shape/` and
`before-rollout-retirement/`; both were cleaned up and are excluded from passing
evidence. This qualifies source-level diagnostic behavior on one kernel, not a
new installed archive, physical hosts, or storage durability.

## SSH management and remote launch

Nine checks use a disposable real OpenSSH server with pinned host keys, two
independent daemon stores, and the source CLI. The active local context points
at a decoy daemon; explicit SSH commands modify only the selected remote
catalogue. The remote helper executable path includes a quote and space.
Remote key generation is refused, so no host encryption key is created or
copied onto the client.

Raw secret creation, compare-and-set update, exact 64 KiB binary input, original
request replay, conflicting replay, and oversized input run through SSH. The
reply-loss fixture forwards all secret metadata headers, lets the real daemon
commit creation and update, then closes the connection before forwarding each
reply. Retrying the same requests returns their original immutable references.
Replaying the old creation cannot rewind the later head. The fixture retains
only metadata, never request bodies or plaintext-derived request hashes.

A client-only syscall trace shows no access to either daemon database, host
encryption key, or `/dev/kvm`. SSH control sockets now honor `TMPDIR` rather
than forcing `/tmp`; the trace verifies the selected RAM-backed directory.
The client has only its executable and OpenSSH in PATH, with no VMM tools.
Changing the disposable server's host key is refused without local fallback
or catalogue mutation. Updating that fixture's explicit pin restores access.

Through the same context, the client launches and executes a real remote KVM
guest using an immutable reference to the original secret revision. Restarting
the remote daemon preserves metadata and exact binary request replay. Daemon
state, contexts, SSH configuration, traces, and logs exclude fixture values and
host-key bytes. All three daemon processes end normally; all 170 observed
client, SSH, helper, daemon, supervisor, formatter, and VMM identities end.
Their counts overlap. Owned RAM-backed state, keys, images, control sockets,
and compiler output are removed.

The retained audit is `.artifacts/secret-ssh/audit-report.json`. This is actual
loopback SSH and KVM behavior on one host, not separate-host or installed-release
qualification. Library and CLI Clippy and Python lint pass.

## Remaining integration

The existing `InstanceSpec.env` is serialized into retained controller and
worker records and supervisor configuration. Resolving secrets into that field
would persist plaintext. The separate reference map and temporary launch input
preserve this boundary.
Keep values out of prepared images, declarations, worker delivery journals,
supervisor files, inspection output, and runtime-generated diagnostics.

Remaining qualification includes the following:

- The service-manager handoff for jailed execution. Jailed qualification
  remains deferred.
- Broader interruption and corruption cases beyond the exercised declaration,
  launch, unavailable-key, wrong-key, revision, and restore checks.
- Durable key and encrypted-record backup/restore on physical storage and
  installed releases. Functional RAM-backed restoration is covered above.

Controller key reconfiguration and rotation, deletion, and revision collection
are unsupported subsequent work. The implemented source feature keeps immutable
revisions rather than collecting values that retained instances may still need.

Application output remains application-controlled; arbitrary applications can
print credentials they receive. The runtime must avoid generating credential
output itself. Full VM and package qualification follows integration and remains
subject to the user's deferral of storage-dependent qualification.
