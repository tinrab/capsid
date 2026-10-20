# Enroll workers with a standalone controller

The enrollment commands establish cluster identity and worker credentials.
After enrollment, a separate [worker agent](workers.md) reports availability,
renews credentials, and runs applications explicitly selected with `run --node`.
Use [service placement](placement.md) to select workers automatically and scale replicas.
Existing standalone applications keep their instance, attempt, volume, and node
identities when you initialize a cluster.

On the controller, select its existing daemon and an explicit private IP address:

```sh
cell cluster init --endpoint 10.0.0.10:9443
cell cluster inspect
cell cluster token --output ./worker-enrollment.json
```

These administrator commands also accept `--context vps`. The enrollment output
file is written on the invoking machine with mode `0600`. Its bearer secret
expires after 15 minutes by default. `--ttl-seconds` accepts 1 through 3600.
Transfer the file privately to the intended worker before it expires.

The endpoint must be a literal private or loopback IP with a nonzero port.
Wildcard listeners, public addresses, and DNS names are rejected. The controller
binds and advertises this address. Endpoint changes and CA rotation are not yet
implemented. Repeating `cluster init` with the same endpoint returns the same
cluster. Restarting the daemon resumes its listener automatically.

On the worker, choose an empty, private state directory:

```sh
cell node join --state-dir /var/lib/cell-worker \
	--enrollment-file ./worker-enrollment.json
cell node probe --state-dir /var/lib/cell-worker
cell node renew --state-dir /var/lib/cell-worker
```

These three commands operate on the invoking worker's files. They reject
`--context` and `--socket`. A join cannot merge another standalone controller,
its execution records, or application storage. A journal already bound to a
standalone authority also cannot become a cluster worker.
Run these commands as the account that owns worker state. The enrollment file
must also belong to that account and have private permissions.

The worker generates its own private key and proves possession through a signed
certificate request. The enrollment file pins the controller CA. The controller
chooses the worker identity and certificate privileges; requested CA or server
privileges in a CSR do not carry into the worker certificate. The TCP listener
exposes enrollment, authenticated identity inspection, and authenticated renewal.
It does not expose the standalone administrator API.

Each enrollment credential accepts one worker and CSR. Repeating that exact
request recovers its original certificate. Reusing the credential for another
worker or key fails. Pending enrollment and renewal files retain their request
and private key before contacting the controller, so a lost response does not
require another node identity or consume another credential.

Worker certificates last 24 hours. Run `node renew` before expiration. Renewal
rotates the key and certificate while preserving node identity. Earlier issued
certificates remain authorized until their original expiry so a lost renewal
response can be retried. The running worker agent renews automatically before
expiry. Enrolled agents support [remote execution](workers.md) and
[live logs and exec attachments](exec.md#remote-workers).
See [expired worker recovery](#recover-expired-worker-credentials) below.
Use `--role proxy` with [proxy join, probe, and renewal](proxy.md). Worker and
proxy commands reject each other's enrollment files and credentials.

To revoke all certificate generations and enrollment retries for one worker:

```sh
cell cluster revoke NODE_UUID
```

Revocation is durable and repeatable. New identity and renewal requests check
the registry and fail for a revoked node, including after controller restart.
The worker's retained local state remains bound to its cluster. It cannot start
as a standalone controller, even if credential files are missing. Worker schema
12 also makes older binaries reject this state before controller initialization.

The controller's signing identity is in `cluster/identity.json`, protected by
the private state directory and file permissions. Enrollment receipts, roles,
certificates, and revocations live in `cluster/registry.db`. Include its WAL and
the signing identity in the [whole-node backup](backup.md). Loss of either
prevents cluster startup; the daemon does not mint a replacement trust root or
silently recreate accepted enrollment history. Controller TLS certificates
refresh on daemon restart and last 90 days. The CA lasts five years; CA rotation
remains separate work.

## Recover expired worker credentials

For proxy identities, use the corresponding [proxy recovery commands](proxy.md#recover-an-expired-certificate).
The controller keeps each node's registered role when issuing recovery certificates.

Stop the agent, retaining its state directory and running applications. On the
worker, export a recovery request as the account that owns that directory:

```sh
	cell node recovery-request --state-dir /var/lib/cell-worker \
	  --output ./worker-request.json
```

The worker retains the new private key locally. The exported request contains
its public CSR, existing cluster and node IDs, and a stable request ID. Transfer
the request to the controller administrator, keeping mode `0600` and ownership
by the account that runs the next command. Select the existing node explicitly:

```sh
	cell cluster nodes --json
	cell cluster recover NODE_UUID --request ./worker-request.json \
	  --output ./worker-certificate.json
```

The signing command also supports a selected SSH context. It uses the protected
administrator API. It accepts an existing, nonrevoked worker and retires all
previous credentials for that node in the same transaction as issuance. It
preserves accepted execution history and the session generation fence.
The worker TLS listener cannot issue recovery certificates.

Transfer the certificate response back to the worker. It contains no private key.
Install it and restart the agent:

```sh
	cell node recover --state-dir /var/lib/cell-worker \
	  --certificate ./worker-certificate.json
	cell worker --state-dir /var/lib/cell-worker
```

Use the agent's existing runtime options when restarting it. Installation first
authenticates the new certificate and retained key against the pinned controller.
The controller must be reachable. A failed verification preserves the old
membership and pending key. Successful installation removes obsolete pending
renewal state. The node ID, execution journal, application attempts, and disks
stay unchanged. Pending recovery prevents agent startup and manual renewal.

Repeat an interrupted request export using a new output path to recover the
same public request. Repeat administrator signing to retrieve the same issued
certificate after a lost reply. Repeating installation of the current recovery
certificate returns its verified identity. Output files are never overwritten.

An expired or superseded recovery receipt cannot issue another certificate.
To abandon that pending key, export a fresh request with `--replace-pending`
and repeat signing. Recovery does not undo revocation or recreate lost worker
history. Restore missing history from backup. The controller retains up to
4096 recovery receipts and refuses further issuance when that history is full.

See [credential recovery verification](../verification/credential-recovery.md).

These contracts cover enrollment and identity operations. Explicit worker
execution is described in [worker agents](workers.md). Automatic service placement
and resource reservations are described in [service placement](placement.md).
[Node draining](drain.md) is available for explicit evacuation. Separately
enrolled proxy routing and broader cluster failure recovery remain
in [the cluster checklist](../plan.md#open-qualification-checklist).
