# Run an enrolled traffic proxy

An enrolled proxy serves a published cluster service directly from its workers.
The controller authorizes routes and receives connection counts. Application
bytes travel between clients, the proxy, and workers. The proxy needs private
network access to the controller and each selected worker's advertised ingress
endpoint. It needs neither KVM nor guest images.

## Enroll

On the controller, issue a private enrollment file:

```sh
cell cluster token --role proxy --output /private/proxy-enrollment.json
```

Transfer the file through your private management channel. On the proxy machine:

```sh
cell proxy join \
  --state-dir /var/lib/cell-proxy \
  --enrollment-file /private/proxy-enrollment.json
cell proxy probe --state-dir /var/lib/cell-proxy
```

The public result contains the node, role, expiration, and certificate
fingerprint. The private key stays in the state directory. The enrollment file
pins the controller CA. Worker and proxy commands reject each other's roles.
Repeating a completed join returns the accepted identity and certificate.

## Serve a service

Deploy a cluster service with declared published guest ports. Its workers must
run with `--ingress-endpoint PRIVATE_IP:PORT`. On the proxy machine, map one or
more of those guest ports to explicit proxy listeners:

```sh
cell proxy serve \
  --state-dir /var/lib/cell-proxy \
  --service web \
  --publish 0.0.0.0:8080:8080
```

`web` is the service name or workload ID on the enrolled controller. The last
port is a guest port declared by that service; undeclared ports are rejected.
The proxy host address and port can differ from the controller's publication.
An omitted IPv4 address binds loopback. The existing controller-local publisher
continues to provide its endpoint.

Ordinary image, environment, and replica updates are followed automatically.
Changing the service's declared guest ports requires a matching new proxy
definition and identity.

The process runs in the foreground and handles SIGINT and SIGTERM. Use your
host service manager for unattended operation. This is TCP forwarding, so HTTP,
WebSocket, or application TLS can pass through it. It does not terminate public
TLS or select services by HTTP hostname.

One proxy identity owns one service and one immutable listener map. Service
names become pinned workload IDs. Reusing a removed service name cannot retarget
an old proxy. Enroll another private state directory for another service or
listener map. Proxy enrollment is a cluster-wide operator privilege for published
services; it is not a tenant permission system.

Startup requires a successful controller subscription before any listener
binds. After startup, cached routes continue admitting connections during a
controller outage while worker validation and scoped capabilities remain valid.
New connections use five-minute worker port capabilities. Already admitted
streams retain the existing idle and session limits. A proxy restart requires
controller connectivity even if its cache remains on disk.

Inspect the local process and routing state:

```sh
cell proxy status --state-dir /var/lib/cell-proxy
```

Status includes process identity, controller connectivity, workload ID, route
generation, listener ownership, and connection counts. An unavailable controller
does not by itself close valid cached traffic. Proxy commands always operate on
the invoking host; explicit `--context` and `--socket` selection is rejected.

## Stop and confirm release

SIGINT or SIGTERM closes the listeners and joins their relays before reporting
release to the controller. Rolling updates count captured proxy handshakes and
streams alongside the controller-local publisher's connections. A killed or
disconnected proxy cannot make the controller forget its old routes or retire
VMs before the route withdrawal barrier is acknowledged.

If the process stops while the controller is unavailable, release confirmation
remains pending. After connectivity returns, retry without reopening listeners:

```sh
cell proxy release --state-dir /var/lib/cell-proxy
```

This command takes the state lock and checks the actual process identity. It
refuses a live proxy. Repeating it is safe, including when the initial subscription
reply was lost and the workload ID was never saved. A superseded actor cannot
release another actor's active ownership. Retain the state directory until
release is confirmed.

A crashed proxy can instead restart with the same definition. Its new durable
incarnation obtains the current route before binding. It acknowledges that
route before the controller can retire superseded service execution.

## Credentials and revocation

A running proxy renews its certificate with an hour remaining in its 24-hour
lifetime. Pending keys and renewal requests survive interruption. For stopped
proxy state, rotate the key and certificate explicitly:

```sh
cell proxy renew --state-dir /var/lib/cell-proxy
```

Renewal retains the node, role, assignment, and controller epoch fence. Prior
certificates remain usable until their original expiration unless revoked.

On the controller, revoke all generations:

```sh
cell cluster revoke PROXY_NODE_ID
```

The running proxy stops when its control request is rejected. Its still-valid
certificate can confirm release of its own listeners after revocation; that
endpoint grants no routes. A disconnected proxy cannot learn revocation
immediately. Existing capability expiry and admitted-stream limits still apply.

## Recover an expired certificate

Keep the original proxy state and stop its process. Generate a retained local
key and a public request, even when the previous certificate has expired:

```sh
cell proxy recovery-request \
  --state-dir /var/lib/cell-proxy \
  --output /private/proxy-request.json
```

Transfer the public request to an operator with controller administration
access. On the controller, select the node ID contained in that request:

```sh
cell cluster recover PROXY_NODE_ID \
  --request /private/proxy-request.json \
  --output /private/proxy-certificate.json
```

Transfer the certificate response back and install it with the retained key:

```sh
cell proxy recover \
  --state-dir /var/lib/cell-proxy \
  --certificate /private/proxy-certificate.json
cell proxy probe --state-dir /var/lib/cell-proxy
```

The controller derives the role from its registry. Recovery preserves the node,
proxy role, actor history, service assignment, and cached routes. It retires all
previous node certificates in the same transaction that records the response.
No private key leaves the proxy. Revoked identities cannot recover.

Repeat the same commands after a lost response. An expired or superseded
response requires a fresh `proxy recovery-request --replace-pending`. A pending
recovery blocks serving and manual renewal until installation finishes. Recovery
requires the current controller; the preceding registry-5 controller can use a
recovered identity but cannot issue proxy recovery certificates.

After recovery, retry `proxy release` to confirm a stopped listener's retained
ownership, or start `proxy serve` with its original definition. Recovery alone
does not release ownership or restart traffic. Enrolling a different proxy does
not clear the old assignment. If the original state is permanently unavailable,
use the external fencing procedure below. See [recovery qualification](../verification/proxy-recovery.md).

## Release ownership after losing proxy state

Use this procedure when the proxy state cannot be recovered. First inspect the
retained ownership through the controller's protected administrator context:

```sh
cell --context control cluster proxy-ownership PROXY_NODE_ID
```

Externally stop the proxy process and every relay it owns. For a lost or
unreachable host, use a power-off or equivalent fence that prevents that host
from continuing cached traffic. Credential revocation and controller
disconnection do not establish that its existing connections have ended.

Inspect again after fencing. Confirm that the actor belongs to the fenced
process or host, then retain the returned `sha256`. Record the fencing action
with the exact digest:

```sh
cell --context control cluster fence-proxy PROXY_NODE_ID \
  --expected-sha256 OWNERSHIP_SHA256 \
  --evidence "hypervisor power-off receipt TICKET_ID; proxy host remains fenced"
```

The controller trusts this administrator assertion. It cannot verify a remote
power-off. It rejects a changed ownership record and leaves the barrier in
place. If inspection shows a different actor, establish its external fence
before submitting another request.

The command atomically revokes the node, releases its retained listeners, and
stores the evidence and receipt. Repeat the same digest and evidence after a
lost response. A changed request conflicts with the retained receipt. Inspect
`proxy-ownership` to retrieve that receipt. Its `fence.expected_sha256` and
`fence.evidence` retain the original retry values. Evidence must contain 1..=1024 bytes
and no control characters; store references rather than secrets.

Normal reconciliation can then finish rollout or removal. It still waits for
worker termination and disk cleanup. This command never stops a remote process,
forgets worker execution, or reactivates a revoked node. To serve again after
fencing, enroll a new proxy identity.

See [external fencing qualification](../verification/proxy-fencing.md).

## State and scope

Keep the private node journal, membership, proxy definition, route cache, and
status together. The shared journal is named `worker.db`; journal 22 retains
the enrolled role and process generations. It contains no proxy VM execution.
Deleting credentials does not turn proxy state into worker state, and the
state cannot start a worker agent or standalone controller.

Registry 7 retains proxy route ownership, acknowledgements, external fencing
receipts, and attachment relay assignments independently of the controller projection. Include the registry and WAL in cluster backups.
Do not clone active proxy state to another host. Cross-host restoration requires
fencing the original source under the [backup contract](backup.md). The registry
currently bounds retained proxy assignments, including closed ones, to 1024.
It does not silently discard old ownership to admit another assignment.

Controller schema 35, node journal 22, Firecracker, and guest formats are
unchanged by attachment relays. Registry-6 controllers refuse registry 7 rather
than ignore relay actor history. The service proxy route wire version remains 1. See
[proxy routing verification](../verification/proxy-routing.md) and
[external fencing qualification](../verification/proxy-fencing.md).

Terminal and file-transfer payloads can use the attachment relay described
below. The portable release passes [69 package checks](../verification/proxy-streams.md#portable-package)
covering routing, attachment relays, recovery, fencing, installation, and fresh
execution. The broader cluster pilot remains open. Reverse tunnels are a later
feature.

## Relay terminal and file attachments

Enroll a separate proxy identity and state directory for attachments. A service
proxy identity cannot change into an attachment relay, or the reverse.

Start workers with an explicit private data listener:

```sh
cell worker --state-dir /var/lib/cell-worker \
  --ingress-endpoint 10.0.0.12:9444
```

On the enrolled relay host, bind its client listener and advertise an address
reachable from your client:

```sh
cell proxy relay --state-dir /var/lib/cell-attachments \
  --listen 0.0.0.0:9445 --advertise 203.0.113.10:9445
cell proxy relay-status --state-dir /var/lib/cell-attachments
```

Use your actual server address for `--advertise`. The relay must reach the
controller's private management listener and the workers' private data
listeners. The client needs TCP access to the advertised relay address. Guest
`sshd`, KVM access on the relay, and SSH access to workers are unnecessary.

Inspect relay availability from the controller context:

```sh
cell --context control cluster relays
cell --context control exec remote -- /bin/echo hello
cell --context control exec -it remote -- /bin/sh
cell --context control cp ./file remote:/tmp/file
```

Current clients select a fresh relay that has acknowledged the worker's current
data address. Once any attachment relay is registered, an unavailable or
revoked relay causes these requests to fail. Current clients do not silently
send those payloads through the controller. Before any relay is registered, the
existing controller transport remains available. Older clients keep using that
transport during upgrades. Controller-local instances retain their local path.

The client obtains a scoped certificate and one-use ticket through the protected
controller API, then connects through the relay using TLS authenticated by the
worker's enrolled identity. The relay reads the worker's TLS server name and
forwards encrypted bytes. It receives neither the attachment private key nor
decrypted terminal output or file contents.

The ticket binds the cluster, worker, instance, attempt, exact operation,
request identity, and relay. The worker claims it once through its current
control session. Worker and proxy authorization share the registry transaction.
The worker checks continued authorization every second; a disconnected or
superseded control session cancels its channels. Application VMs and guest exec
processes retain their existing lifetimes. Reattach with the original request ID
and attempt after a lost connection.

File copy retains upload bindings, content validation, guest receipts, and
acknowledgements. Stopped-instance copy retains independent management grants,
termination proof, and scratch ownership until its transfer body ends. Completed
copy receipts may be returned without transferring file bytes again.

Copy route setup allows 45 seconds for cold management-image preparation.
Admission certificates last 60 seconds. Pending tickets expire after 10 seconds,
or 45 seconds for management acceptance. Active tickets require a renewed
12-second control lease. Copy sessions retain their existing transfer deadline;
other delegated channels have a 24-hour maximum. The shared controller broker
bounds controller and delegated tickets together to 32 total and eight per
worker. Each relay accepts at most 32 encrypted connections and bounds TLS hello
parsing to 64 KiB and five seconds.

Registry 7 retains relay addresses, process generations, sequence receipts, and
acknowledged worker destinations. Addresses are immutable per identity. Node
journal 22 and controller schema 35 are unchanged. Registry-6 controllers refuse
the new registry. Keep the relay definition, status, membership, and node
journal together when restoring its state, and fence the original process.

Attachment authorization remains dependent on the controller. Controller loss
cancels these channels; new authorization waits for recovery. This differs from
cached public service ingress. Reverse tunnels remain a later feature.
