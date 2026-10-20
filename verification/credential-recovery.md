# Worker credential recovery verification

Expired credentials can be replaced without enrolling another node or replacing
its execution history. The worker retains a new key and exports a public CSR.
The controller administrator signs that request through the protected daemon
API. The worker verifies the resulting certificate and key over mTLS before
replacing its membership. See the
[operator workflow](../docs/cluster.md#recover-expired-worker-credentials).

## Authority and replay

The request names the existing cluster, node, and a stable request ID. The
administrator also selects the node explicitly. Recovery requires an existing,
nonrevoked worker. It cannot change cluster ownership or revive a revoked node.
The public worker TLS listener exposes no recovery issuer.

One SQLite transaction retains the recovery receipt, removes all earlier
credentials for that node, and inserts the replacement certificate. A failed
transaction preserves the original credential. An identical request retrieves
the same certificate. Changed inputs under an accepted request ID fail.
Expired or superseded receipts cannot issue another certificate.

Registry schema 3 retains recovery receipts independently of active certificates.
It preserves session history and its generation fence. Controller schema 31
prevents older daemons and installers from ignoring this format. Worker schema
20 and the application and management protocols remain unchanged.

Worker-local preparation and installation take the existing agent lock. A pending
recovery prevents agent startup and manual renewal. Verification failure preserves
the pending key and current membership. Successful installation publishes
membership atomically, then removes obsolete renewal and recovery files.
Installation retry can recover after either publication or cleanup interruption.

Export retries retain the same key and request. `--replace-pending` explicitly
abandons that key when a fresh request is needed. Private keys never appear in
either exchange file. Output paths are reserved before credential changes and
are never overwritten. Recovery requires retained worker history and reachable
controller authority; it does not rebuild lost state.

## Checks

Five new Rust tests cover actual expired TLS, installation and issuance replay,
unchanged worker history, superseded requests, changed inputs, transaction
rollback after old-credential deletion, wrong response keys, foreign clusters,
revocation, and worker locking. The workspace suite passes 342 tests. Clippy
passes for all targets and features with warnings denied.

`scripts/test_credential_recovery.py` uses the real CLI and Firecracker. Its
eight checks cover:

- An active agent prevents credential mutation without disturbing its application.
- A genuinely expired X.509 certificate cannot probe, renew, or connect while
  the original VM and disk survive. OpenSSL signs the fixture's expired leaf
  with its retained CA and verifies that chain at an earlier valid time.
- Controller upgrade migrates the previous registry and preserves the existing
  node and VM.
- Request export retries retain one key and leave the execution journal
  unchanged. A mismatched selected node is rejected. An occupied output path
  causes no certificate issuance.
- Controller SIGKILL preserves the issued recovery receipt. Repeating signing
  returns the identical response while the original VM remains live.
- A wrong-key response cannot replace membership. Verified installation and
  its retry preserve the worker journal byte for byte and remove pending files.
- The recovered agent reconnects with a later generation, the same VM process
  identity, disk inode, application attempt, and configuration. Retained data
  remains readable and the application entrypoint has run only once.
- Normal remote stop and removal collect the original disk afterward.

The fixture begins with the genuine preceding controller and agent release.
It introduces expiration only after stopping the agent. Its CA and leaf keys
remain inside the owned temporary directory and never enter evidence reports.

## Portable package

The archive is `.artifacts/worker-credential-recovery/cell-linux-amd64.tar.gz`,
with 39,489,774 bytes.

```text
archive SHA-256: 9511d471a4cceec7efc7d5e8069029cfcb266f6231174f786ad89f5cb95b8d4a
CLI SHA-256:     f5d78f23450e44a6173ece4fa7f5c3d45f5fad12ffb46fdb6efe81935b0b4fae
```

The genuine predecessor is
`.artifacts/remote-stopped-copy/cell-linux-amd64.tar.gz`, with SHA-256
`0841db7ca61c6cc6b5f1570620135d954e9dd3489dd3eb78e0a5e019753617aa`.
It uses controller 30, worker 20, and registry 2. Firecracker 1.17.0 and the
packaged guest inputs are byte-identical between releases.

The exact portable executable is exercised by the eight recovery checks and
30 installer checks at all six interruption boundaries. The installer also
refuses an incompatible downgrade before changing the active selection.

`.artifacts/worker-credential-recovery/qualify.py` runs these checks sequentially.
`audit.py` in that directory verifies the archive and executable, 293 frozen
source and helper files, driver hashes, all six upgrade reports, recorded
process identities, and owned cleanup. Its machine-readable result is
`report.json` in the same directory.
All 55 recorded qualification process identities and seven additional fixture
identities have ended. Temporary build inputs are removed, saving about 248 MiB.
The release, genuine predecessor, frozen sources, and reports remain available.

Reproduce the feature exercise with:

```sh
	uv run --offline python scripts/test_credential_recovery.py \
	  --archive .artifacts/worker-credential-recovery/cell-linux-amd64.tar.gz \
	  --older .artifacts/remote-stopped-copy/cell-linux-amd64.tar.gz \
	  --report-dir /var/tmp/cell-credential-report \
	  --diagnostic-unjailed
```

These are one-kernel diagnostic checks. Physical two-host operation, CA rotation,
lost-history reconstruction, and production containment remain separate work.
Recovery history is capped at 4096 receipts and is not automatically pruned.
