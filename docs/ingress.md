# Publish a service across workers

Cluster services can keep one host port while their replicas run on enrolled
workers. The publisher runs independently on the controller host. Application
bytes travel directly between that publisher and the selected worker over mTLS.

Start each eligible worker with a private data address reachable from the
controller host:

```sh
cell worker --state-dir /var/lib/cell-worker \
	--ingress-endpoint 10.0.0.21:9444 --label pool=compute
```

Use the agent's existing runtime options. Supply the endpoint and labels again
after restarting it. The endpoint requires a literal private or loopback address
and a nonzero port. It is separate from the controller's management listener.
Check the accepted `report.ingress` value in `cell cluster nodes --json`.

Use an image named `web-app` that serves TCP port 80. Save this declaration as
`web.toml`:

```toml
name = "web"
kind = "service"
image = "web-app"
replicas = 2
egress = "none"
publish = ["127.0.0.1:8080:80"]

[resources]
cpu = 1
memory = "128MiB"
writable = "64MiB"

[placement]
mode = "cluster"

[placement.labels]
pool = "compute"
```

Deploy through the selected controller:

```sh
cell deploy ./web.toml
cell workload inspect web
cell scale web --replicas 1
```

The example frontend is `127.0.0.1:8080` on the controller host. Choose an
explicit public bind address to expose it beyond that host. The worker data
endpoint stays private. Configure application readiness when traffic must wait
for a startup probe.

Workers without an active ingress listener are excluded from placement for
published services. An older certificate is renewed automatically before the
listener starts. Upgrade the controller first. Recover an expired credential
through the [operator workflow](cluster.md#recover-expired-worker-credentials).

Reapply a changed definition for a rolling update. The same frontend selects
ready replicas in round-robin order. Each connection keeps its original instance,
attempt, and guest-port mapping. Scale-down withdraws new connections and drains
existing ones before stopping the old VM. Scale-to-zero keeps the frontend bound
and refuses new forwarding. `cell workload rm web` releases it.

## Routing and authority

```mermaid
flowchart LR
    Client -->|TCP| Publisher[Independent publisher on controller host]
    Publisher -->|mTLS and framed TCP| Worker[Private worker listener]
    Worker -->|vsock| App[Declared guest TCP port]
    Controller -. route selection and credentials .-> Publisher
```

The publisher verifies the accepted workload revision, instance, and attempt.
Short-lived client certificates authorize one node, service, revision, instance,
attempt, and guest port. The worker checks accepted instance ownership and the
ready application VM before opening that port. The listener cannot select host
paths, management services, or arbitrary upstream addresses.

Worker certificates authenticate their assigned node name through standard TLS.
The network connection uses the advertised IP directly and needs no DNS lookup.
Port certificates cannot authenticate as workers or TLS servers. Ordinary worker
credentials cannot authorize an application connection.

Routes retain their [generation and drain contract](service-publications.md).
Credential refresh preserves the selected backend identity. Private credentials
for withdrawn targets are collected, including incomplete atomic-write files
left by controller loss.

## Outages and limits

The publisher and running VMs survive controller process loss. Existing streams
continue. New connections can use cached route credentials until those
credentials expire, at most five minutes after issuance. Routing changes and
new authorization require the controller. Restoring controller connectivity
refreshes the credentials without changing the public listener.

An admission certificate must be valid when a channel opens. Its later expiry
does not interrupt that admitted connection. Streams have a five-minute idle
timeout and a 24-hour maximum lifetime. Drain policy, VM termination, publisher
loss, and worker agent shutdown can close them earlier. Failed streams are not
replayed against another backend.

Each worker admits 16 data connections, including TLS handshakes. Each publisher
also retains its existing 16-connection limit. Data admission is separate from
worker management channels, so a saturated data listener does not consume exec
or lifecycle connection slots.

When connected, worker revocation stops the agent's data listener and streams
while preserving independent VM execution. A disconnected worker cannot learn
new revocations immediately. Cached credentials and admitted sessions retain
the limits above.

This is TCP publication through the existing service publisher. HTTP host routing,
public TLS termination, a separately enrolled proxy host, and reverse tunnels
remain later work. Direct `run --node -p` is unsupported; publish through a
cluster service declaration. See [ingress verification](../verification/remote-ingress.md)
for the exercised scope.
