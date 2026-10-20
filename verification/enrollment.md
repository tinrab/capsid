# Cluster authority and worker enrollment

The first cluster enrollment implementation promotes an existing standalone
node, issues role-scoped enrollment files, and enrolls empty worker state.
Workers use locally generated keys and a controller CA pinned in the enrollment
file. Subsequent identity and renewal requests use mTLS. The public workflow is
in [cluster.md](../docs/cluster.md).

## Design and ownership

Three enrollment designs were considered:

| Design                                                | Consequence                                                                                                      |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Trust the first presented key                         | First contact has no independently pinned controller identity.                                                   |
| Controller generates worker private keys              | Worker private keys cross the enrollment channel and need central handling.                                      |
| Worker CSR with a pinned CA and single-use credential | The worker retains its key, proves possession, and authenticates the controller before redeeming the credential. |

The implementation uses the third design. CSR parsing verifies the signature;
the issuer replaces requested identities, CA constraints, key usage, and
extended key usage. Worker certificates have only worker client privileges.
[rcgen CSR verification](https://docs.rs/rcgen/0.14.10/rcgen/struct.CertificateSigningRequestParams.html)
and [rustls client verification](https://docs.rs/rustls/0.23.46/rustls/server/struct.WebPkiClientVerifier.html)
describe the underlying library contracts.

The controller stores the signing key in its protected identity file, separately
from `cluster/registry.db`. The registry retains accepted enrollments, public
certificates, renewal receipts, and revocations. It stores token digests rather
than bearer secrets. This is independent accepted authentication history, not
part of the recoverable controller projection. A committed signing identity
without its matching registry, or a registry without its retained identity,
blocks startup rather than creating a replacement authority.

Bootstrap first publishes a private pending identity, then initializes the
registry, then commits the identity file. Retries can complete an empty registry
left by interruption without changing the CA. Enrollment and renewal acceptance
commit their certificate and receipt in one SQLite transaction. An identical
retry returns the accepted certificate. Revocation denies every generation and
accepted enrollment retries. Old certificates stay usable until their original
expiration unless the node is revoked, preserving renewal retry access.

Worker schema 12 retains cluster ID and CA digest independently of credential
files. Joining refuses an existing standalone controller or bound local
authority. Binding local controller authority likewise refuses cluster-worker
ownership. Missing or damaged modern ownership rows fail closed. Worker
credentials must also match the local node ID and cluster binding when loaded.
Deleting credentials cannot silently turn a worker into a standalone controller;
older worker-11 binaries reject the newer journal before controller creation.

The private TCP listener has 32 connection slots, a ten-second connection
deadline, bounded bodies, and no administrator routes. Optional client
certificates permit initial token enrollment; every worker identity or renewal
operation requires a verified, registered, unexpired, unrevoked worker
certificate. Local administrator operations use the existing protected Unix
socket or SSH transport.

Both administrator and TCP requests hold independently tracked permits while
blocking authentication I/O runs. Shutdown stops the listener, cancels connection
tasks, and drains those permits before releasing the daemon state lock. A real
SQLite write-lock reproducer showed the earlier candidate could return from
shutdown before a cancelled token writer committed. The final implementation
waits for that writer. The failed baseline and passing regression logs are
`shutdown-baseline.log` and `shutdown-fixed.log` under the artifact directory.

## Verification scope

Twelve added Rust tests cover endpoint policy, bootstrap retries and incomplete
publication, missing registry refusal, role and expiry checks, duplicate and
conflicting enrollment, invalid CSR signatures, receipt rollback, renewal
deduplication, revocation, credential loss, and copied credential rejection.
They inspect a signed malicious CSR's resulting extensions and verify that an
expired certificate fails rustls validation.

Real TCP and TLS tests cover enrollment, key rotation, controller listener
restart, revocation, and copied credential rejection. Another deliberately accepts
TLS enrollment and renewal responses without publishing local membership,
then recovers those exact certificates through the retained pending requests.
These tests model loss of the client response. They do not kill a worker client
at that boundary.

`scripts/test_enrollment.py` drives the actual CLI and a surviving KVM microVM.
It checks promotion, durable enrollment, renewal, revocation across controller
SIGKILL, role fencing under old and new binaries, and missing registry refusal.
The final driver retains a named volume and verifies both its identity and
application-written data across promotion and recovery. It also closes token
command output and verifies the completed private enrollment file survives.

Native qualification reports, frozen drivers, source snapshots, and the package
are retained under `.artifacts/enrollment-ready`. The topology uses one kernel
with independent controller and worker state directories. It establishes actual
TLS and CLI behavior, not two-machine workload scheduling or host containment.

The retained package audit is rerunnable:

```sh
uv run python .artifacts/enrollment-ready/audit.py
```

## Qualified package

The final archive is `.artifacts/enrollment-ready/cell-linux-amd64.tar.gz`,
38,365,409 bytes, SHA-256
`24544bb2e126b63190bab4eb6c7804be29a341f9850073607bff6f516aaababe`.
Its static CLI SHA-256 is
`63dde79e2b8c6e33b1c77e3ca9da5cf3417fc0288f8801973851803de4c449a5`.
The manifest declares controller 25 and worker 12. Guest artifacts and
Firecracker 1.17.0 are unchanged; Rust still comes from the host.

All 267 workspace tests pass with all features, and Clippy passes with warnings
denied. The exact archive passes 87 native checks without executable overrides:
11 enrollment checks, seven node identity checks, three authority binding checks,
six controller recovery checks, 17 cold restore and inventory checks, 13 installer
format checks, and 30 upgrade checks across all six interruption points.
The genuine predecessor is the retained worker-11 archive. All 114 distinct
observed process identities ended. Final reports use `*-final` names; earlier
candidate reports retain their own checksums.

The audit verifies actual archive bytes, frozen source and driver snapshots,
native report agreement, the failing and passing shutdown regression, and process
cleanup. Temporary node state, duplicate guest build inputs, and the unused
intermediate archive were removed. The final archive, predecessor, original
candidate, source snapshots, and reports remain available.

## Remaining work

This section records the limits of the enrollment increment. Subsequent
[worker sessions](worker-sessions.md) and
[credential recovery](credential-recovery.md) add automatic renewal and the
explicit expired-credential workflow.

The execution agent, controller-worker attempts and observations, reservations,
placement, proxy routing, and drain are not implemented by enrollment. Node
certificate renewal is explicit; automatic renewal and expired-worker recovery
remain pending. Controller server certificates refresh at restart, with a
90-day lifetime. CA and endpoint rotation need their own contracts.

These checks do not establish cluster backup/restore after uncertain source
loss, credential revocation at a disconnected future proxy, or arbitrary
power-loss behavior on the host filesystem. Keep those pilot requirements open.
