# Local networking

Cell publishes declared TCP ports through an independent host process and guest agent over vsock. Ordinary instances use their supervisor; new declared services use a [service publisher](service-publications.md). New CLI runs default to public IPv4 egress with protected destinations blocked. `--egress none` omits the network device while preserving exec and published ports.

## Egress policy

```sh
cell run --egress public IMAGE
cell run --egress none IMAGE
```

`CELL_EGRESS` selects the client default when `--egress` is omitted. Diagnostic fixtures use `CELL_EGRESS=none`. API input and stored records without an egress field retain their original isolated behavior. When retrying a request created before public egress support, select `--egress none`; changing its policy conflicts with the original input.

Public egress requires `CAP_NET_ADMIN`, `CAP_SYS_ADMIN`, enabled IPv4 forwarding, PID namespace support, and the host networking tools in the compute node's namespace. `nix develop` supplies those tools, including dnsmasq, conntrack-tools, and util-linux's `unshare`. The daemon checks prerequisites before admitting a new named run. It does not enable global host forwarding or silently fall back to isolation. The diagnostic acceptance suite supplies these capabilities in disposable user and network namespaces without modifying the host network.

Each independent supervisor reserves a non-overlapping `/30` uplink from `100.127.0.0/16`, records its lease before effects, and enters a private network namespace. Kernel socket reservations prevent concurrent supervisors from choosing the same slot, including across separate daemon state directories. Existing node routes, including host routes, exclude occupied ranges. Node tables keep uplinks reserved after a dead namespace loses its interface, until collection removes NAT state. Allocation checks again while holding its socket reservation. Inside each namespace, guest address `172.30.0.2` connects through a TAP to gateway `172.30.0.1`. Filtering and NAT operate at both the instance and node boundaries.

Filters reject spoofed IP and MAC sources, IPv6 frames, private, shared, loopback, link-local, metadata, multicast, and reserved destinations. All node IPv4 addresses and explicit protected public endpoints are denied. Node filtering checks the actual destination after node DNAT, including for established traffic. Connections to node services and peer uplinks are denied. This is destination filtering, not a domain allowlist.

The guest runtime writes managed resolver settings inside the application filesystem before launch. It atomically replaces `/etc/resolv.conf` without following its leaf symlink or modifying another hardlink. Account resolution and DNS file operations remain rooted in the application filesystem. A bounded dnsmasq resolver uses one public upstream, default `1.1.1.1`, with no ambient host resolver or hosts file. It supports UDP and TCP clients, a 256-entry cache, at most 16 outstanding UDP forwards, and eight TCP workers. Excess UDP queries receive a refusal; excess TCP clients can wait in the bounded kernel listen backlog. The guest cannot select arbitrary host resolver endpoints.

The resolver runs in foreground mode inside a dedicated PID namespace. Its lifetime owner is tied to the supervisor through a parent-death signal, and `unshare --kill-child` ties the namespace's init process to that owner. Losing init terminates every TCP worker. This permits concurrent TCP processing without leaving workers behind after supervisor loss. Debug mode is unsuitable here because one incomplete TCP request blocks UDP resolution. See the [dnsmasq manual](https://thekelleys.org.uk/dnsmasq/docs/dnsmasq-man.html) and [unshare's process-tree behavior](https://man7.org/linux/man-pages/man1/unshare.1.html).

At saturation, the resolver has one lifetime owner, one dnsmasq parent, and eight workers. Each process inherits hard limits of 128 file descriptors, 64 MiB virtual address space, and no core files, or stricter inherited limits. The address-space limit applies per process. The forwarder's selected execution identity is retained, including on rootless nodes with one mapped UID.

Select node DNS and additional protected addresses when starting the daemon:

```sh
cell daemon --state-dir /var/tmp/cell --diagnostic-unjailed --dns-upstream 1.1.1.1 --egress-deny 203.0.113.10
```

The upstream must be public and cannot be explicitly protected. The supervisor persists its selected node settings. Existing networks survive daemon loss with the same VMM, namespace, DNS process, and port listeners. A daemon upgrade adopts existing supervisors with their original resolver, limit, and cleanup behavior. New attempts use the updated backend; upgrading the daemon does not retrofit these limits onto an existing VM. If the supervisor dies, its resolver receives a parent-death signal and the worker stops the orphaned VMM and records the instance as unknown. It confirms VMM termination before collecting the orphan network. Interface aliases and table ownership comments protect foreign resources during idempotent cleanup.

Real internet DNS, HTTP, and certificate-verified TLS are exercised through a disposable rootless node by `scripts/smoke_egress.py`. The flake supplies slirp4netns for that node's external link; Cell still owns each VM's TAP, filtering, NAT, and DNS. `scripts/test_egress_dns.py` separately verifies upstream TCP retry, cache behavior, UDP and TCP saturation, recovery, exec, stop, and resolver process termination. Jailed host qualification is deferred.

## Brokered egress

A broker route forwards requests to one fixed HTTPS upstream and adds a managed
secret as `Authorization` or `X-API-Key` on the host, so a guest can call an API
without ever holding its key. Routes belong to an egress policy (`cell egress
put`). Two egress modes pin a policy revision:

```sh
cell run --egress-policy NAME IMAGE              # restricted: only the policy's destinations and brokers
cell run --egress-policy brokered:NAME IMAGE     # public egress plus the policy's brokers
cell deploy agents.toml --egress-policy brokered:NAME
```

The guest reaches a route at `$CELL_BROKER_URL/ROUTE/PATH`, plain HTTP on its
private link to the attempt's host gateway; TLS to the upstream is verified on
the host. Brokered egress sets no proxy variables, so other traffic leaves
directly. A route admits only its listed methods and exact paths, and passes
only `Accept`, `Content-Type`, and its own `request_headers` upstream. It
returns only content, caching, and `Retry-After` headers plus its own
`response_headers`. Pass-through lists can never name credential, cookie,
routing, or framing headers. Each attempt has the policy's and the route's
request, byte, and concurrency allowances; `cell egress status INSTANCE` shows
usage, and a guest sees its routes with `GET /v1/brokers` on its socket.
Refusals carry `x-cell-egress-error`: `policy_denied`, `quota_exceeded`,
`authority_unavailable`, or `upstream_or_authority_failure`.

A sandbox's children may use no egress policy or the parent's own pinned
policy, never another. `examples/ledgers/anthropic.sh` publishes a route for
Anthropic's Messages API; `examples/ledgers/agents.py` calls it with the
official SDK.

## Network budgets and admission

New attempts use the budget compiled from [network/limits.json](../network/limits.json). These limits apply to the egress NIC. Vsock management and published TCP streams keep their separate bounds.

| Resource             | Per-instance limit                                             |
| -------------------- | -------------------------------------------------------------- |
| Active tracked flows | 1,024                                                          |
| New flows            | 128 per second, with an initial burst of 1,024                 |
| Packets              | 20,000 per second in each direction, with a 4,096-packet burst |
| Bytes                | 8 MiB per second in each direction                             |
| Byte bucket capacity | 9 MiB, including the 1 MiB extra burst                         |

The packet and byte limits drop excess traffic. They do not queue it for later delivery. Source validation precedes guest traffic admission, and both directions are limited before namespace connection tracking. New-flow limits apply only to an unconfirmed first packet, so repeated one-way UDP packets do not consume new-flow tokens.

Closed TCP tracking entries can outlive the active-flow count. Cell applies flow-specific `TIME_WAIT` and closed-state retention of 120 and 10 seconds in both NAT namespaces. These policies and the new-flow rate constrain churn without changing global host timeout settings. The [nftables manual](https://netfilter.org/projects/nftables/manpage.html) describes connection counts, token buckets, and flow-specific timeout policies. Its byte bucket includes the rate's byte value plus the configured extra burst.

Application and builder admission share one reservation calculation. Each instance reserves guest RAM plus 128 MiB of VMM and supervisor overhead. Public egress adds 768 MiB: 640 MiB for the ten possible resolver processes at their address-space ceilings, plus a 128 MiB kernel-network allowance. A default 512 MiB public instance therefore reserves 1,408 MiB; its isolated equivalent reserves 640 MiB. These are conservative admission amounts, rather than measurements of typical RAM use. The kernel allowance is not a separately enforced kernel-memory ceiling in diagnostic mode.

An application exit alone does not release its reservation. The worker keeps it until the supervisor, VMM, and resolver have ended and owned network cleanup has completed. Termination proof persists across reconciliation and daemon restart. Removing the instance's private files remains a separate operation.

To verify these budgets, build the network OCI fixture and use the fault-enabled host executable:

```sh
uv run --no-project scripts/build_oci_fixture.py --mode network --output fixtures/oci/network
cargo build -p cell-cli --locked --features fault-injection --target-dir target/faults
uv run --no-project scripts/test_network_limits.py --report-dir /tmp/cell-network-limits
cargo build -p cell --example network_lease --locked
uv run --no-project scripts/test_network_slots.py --report-dir /tmp/cell-network-slots
```

The first suite runs real VMs and uses a private mount namespace to test admission against a controlled 2 GiB memory view. The second drives the production lease backend directly to force overlapping allocation candidates, owner loss, repeated cleanup, and corrupted lease metadata. Neither changes the caller's host network or memory view.

## Publish a service

Start the daemon with the current trusted guest bundle, as described in [the README](development.md#run-a-local-oci-image). With `cell` on your path and the daemon socket selected:

```sh
cell run -d --name web -p 8080:80 nginx:alpine
curl http://127.0.0.1:8080/
cell ps
cell logs web
cell inspect web
cell stop web
cell rm web
```

Detached run reports process launch. An application may need more time before accepting HTTP connections. `ps` shows bindings for running instances; inspection retains their original declarations after stop.

The syntax is `[IPv4:]HOST_PORT:GUEST_PORT[/tcp]`. Ports must be in `1..65535`. Repeat `-p` for several ports. An omitted address means `127.0.0.1`. To accept connections on all host IPv4 interfaces, explicitly use `-p 0.0.0.0:8080:80`. Hostnames, IPv6, UDP, port ranges, multicast, and broadcast bindings are unsupported. Image `ExposedPorts` metadata does not publish anything.

For ordinary runs, the supervisor reserves every host listener before preparing instance disks or spawning Firecracker. A conflict releases earlier reservations and prevents VM launch. New declared services reserve their listeners before image acquisition and retain them across VM stop/start. Different VMs can publish the same guest port on distinct host bindings.

## Forwarding and lifecycle

Configured [application readiness](readiness.md) gates new forwarding handshakes
inside the guest. Failed checks withdraw new connections while existing streams
continue. Exec, copy, and logs remain available. Without a configured check,
publication follows process creation. Stopping an ordinary instance closes its
listeners and existing streams. New declared services keep their host listeners
until declaration removal, while stopping the VM ends its connections.

Only ports declared at creation enter the guest forwarding policy. The agent connects to `127.0.0.1:GUEST_PORT` inside that VM. It cannot forward arbitrary destinations. Management remains on its separate vsock port.

For ordinary runs and legacy declarations, the independent supervisor owns the listeners and connections. Both survive controller loss and recovery without replacing the VM. Creation retries retain their original bindings and attempt. Stop closes forwarding connections and listeners before reporting the stopped observation. VM loss also releases listeners and preserves an unknown application outcome when its exit was not observed. Writable-disk cleanup still waits for confirmed VMM termination. The [service publication contract](service-publications.md) describes ownership and recovery for new declarations.

Each instance permits at most 16 publications and 16 concurrent forwarding connections, including handshakes. Handshakes have a two-second absolute deadline. Relays use two 16 KiB payload buffers and request bounded TCP socket buffers. Idle connections close after five minutes. This is a connection timeout, not a VM lifetime limit. Connection exhaustion must leave exec and stop responsive.

The transport carries bounded frames with directional end-of-stream messages and completion receipts. This preserves TCP half-close and response delivery over Firecracker's transport, whose host-socket EOF handling closes both vsock directions. See [Firecracker 1.17's connection implementation](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/vmm/src/devices/virtio/vsock/csm/connection.rs) and [vsock documentation](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/vsock.md).

## Versions and upgrades

Application management protocol 2 remains unchanged. Forwarding has its own version, 1, on vsock port 1026. Prepared metadata remains schema 2 and has an optional `tcp_forwarding_version` capability. Older prepared images without that capability can run without publications. Publishing them fails before VMM creation; reimport or pull with the current bundle to prepare a compatible runtime.

Trusted guest bundles use the [current bundle schema](versions.md) and require forwarding capability 1 and egress capability 1. Rebuild with `uv run --no-project scripts/build_builder.py`. Prepared metadata remains schema 2 with optional capabilities. Older prepared images can run with `--egress none`; public egress requires reimporting or pulling with the current bundle. The controller schema retains egress intent alongside attempt history and volume references. Older records retain no publications and isolated egress. The worker journal guards snapshot protocol 2 and volume-aware ownership. Image catalog schema 2 is unchanged. The CLI checks daemon network capabilities before image acquisition.

See [verification results and reproduction commands](../verification/networking.md). These tests use explicit diagnostic execution and do not qualify the jailed host path.

## Interrupted setup and cleanup

Supervisor snapshots use protocol 2. `not_started` proves that no VMM was spawned. The supervisor persists `starting` before process creation, then records the observed child identity. If that creation result is lost, the worker retains uncertain execution and storage. Older protocol-1 snapshots keep their conservative behavior, and already-running protocol-1 supervisors remain supported.

If a supervisor dies during network setup before `starting`, the worker can collect its network and private storage without guessing about a VMM. Stop requests received during setup are checked again before spawn. Confirmed application exits remain in the worker journal even if network cleanup is interrupted. Create retries with an observed unknown outcome return that error promptly and keep the original request identity.

The supervisor creates both veth ends in its private namespace, assigns the ownership alias, and only then moves the tagged node end into the parent namespace. This avoids exposing an untagged interface if setup is interrupted. Linux does not apply the alias supplied in the initial link-creation request on the tested host.

During ordinary teardown, the supervisor pins its private namespace while returning to the node namespace and deleting the interface. This prevents asynchronous kernel namespace destruction from removing the veth between the ownership check and deletion. The pin closes after cleanup or on supervisor death.

After confirming termination, cleanup validates the node table's owner and declared uplink, deletes tracking entries for that owned original source address, and then removes the table. The table keeps the source subnet unavailable during interrupted collection. Unrelated tracking entries remain intact. The [conntrack manual](https://netfilter.org/projects/conntrack-tools/conntrack-manpage.html) defines the original-source filter used by cleanup.

`test_egress_faults.py` injects failures at eight setup and four cleanup boundaries, including tracking deletion. It also exercises cancellation and foreign interface and table ownership collisions. The worker refuses foreign resources and resumes collection after the fixture resolves the collision. Cleanup failures retain a bounded diagnostic in the attempt's `network-cleanup-error.json` without replacing a confirmed application exit.

## Egress development

A separate [network-policy proof](../network/README.md) covers spoofed packets and a reproduced host-DNAT bypass. `scripts/test_egress.py` drives the integrated CLI, managed DNS including TCP, daemon restart, concurrent public instances, isolated execution, forced supervisor loss, and collection. Both use real VMs and disposable networks. See [verification](../verification/networking.md) for exact artifacts and remaining qualification work.

Current controller and worker schema versions are listed in [protocol versions](versions.md).

## Optional host libp2p networking

`cell peer` runs application networking without a Cell daemon, enrollment,
Firecracker, or guest assets. It uses TCP, Noise, and Yamux with persistent peer
keys. Existing Cell networking remains the default.

Initialize each peer's private state directory explicitly:

```sh
cell peer init --state-dir ./peer-a
cell peer init --state-dir ./peer-b
```

Each command prints its public PeerId. Create a JSON configuration for each
peer, replacing `PEER_B` below with the other peer's identity:

```json
{
  "network": "local-objects",
  "listen": ["/ip4/127.0.0.1/tcp/19001"],
  "advertise": [],
  "peers": [
    {
      "id": "PEER_B",
      "addresses": ["/ip4/127.0.0.1/tcp/19002/p2p/PEER_B"],
      "protocols": ["echo-v1", "objects-v1"],
      "gossip": true
    }
  ],
  "protocols": ["echo-v1", "objects-v1"],
  "topics": ["objects"],
  "relays": [],
  "relay_server": null,
  "limits": {}
}
```

For peer B, use port `19002`, authorize peer A, and use peer A's address at port
`19001`. Both peers need the same network identifier and explicit permissions.
The network identifier is public and grants no authority by itself.

```sh
cell peer run --state-dir ./peer-a --config ./peer-a.json --echo --validate-announcements
cell peer run --state-dir ./peer-b --config ./peer-b.json --echo --validate-announcements --object ./object.bin
```

Run those peers in separate terminals. In another terminal, inspect the actual
connections and exchange a binary request:

```sh
cell peer inspect --state-dir ./peer-a
cell peer request --state-dir ./peer-a PEER_B echo-v1 --input ./request.bin --output ./response.bin
cell peer subscribe --state-dir ./peer-a objects
```

Subscribe peer B to `objects` as well before publishing. Its inspection output
lists the SHA-256 digests of locally served objects. Announce one digest and
fetch the object through peer A:

```sh
cell peer announce --state-dir ./peer-b objects SHA256
cell peer fetch --state-dir ./peer-a PEER_B SHA256 --output ./received.bin
```

`fetch` verifies the bytes before writing them. `--validate-announcements`
accepts only the shape of a lowercase SHA-256 announcement. Applications remain
responsible for application signatures, object meaning, and any ledger rules.
Without a validator, the runtime rejects incoming gossip.

For an explicit relay, run a peer with `relay_server` set to `{}`, an advertised
TCP address, and an allowlist containing both participants. Configure that relay
as a known peer on each participant. Add its full address ending in `/p2p/RELAY`
to `relays` to request a reservation. A destination address through it has the
form `/ip4/IP/tcp/PORT/p2p/RELAY/p2p-circuit/p2p/DESTINATION`. Inspection reports
whether each established connection is direct or relayed.

The relay server defaults to 16 reservations, 16 circuits, a 600-second
reservation lifetime, a 600-second circuit lifetime, and 512 MiB per circuit.
Set `relay_server.bytes_per_second` to bound aggregate relay I/O. Its default
is 64 MiB per second. A forwarded byte consumes allowance when the relay reads
one leg and writes the other. Negotiation and the relay host's other substreams
share this allowance. Active I/O directions receive fair shares, with a 20 ms
refill interval and no accumulated idle burst. Configure headroom for control
and handshakes alongside bulk transfers.

`relay_server.idle_seconds` defaults to 60. A successful read or write extends
that substream's idle deadline. A stalled circuit closes when either leg reaches
the deadline. Protocol keepalives count as wire activity. The absolute circuit
lifetime still bounds a circuit that remains active. These limits run below
the upstream relay forwarding handler and apply to encrypted transit bytes.
The allowance measures multiplexed substream I/O. Outer TCP, Noise, and Yamux
framing overhead is outside that byte count.

Relay inspection includes `status.relay_server` with the accepted limits,
current reservation peers, active circuits, denied and failed circuit counts,
and transit bytes, rate waits, and idle timeouts. Runtime `status.failures`
contains saturating counters for fixed diagnostic categories. Failure events
include the category and a bounded reason. Counters retain no payloads or
unbounded history indexed by peers. They reset with the runtime incarnation.

The private API socket belongs to the invoking user inside the identity
directory. It is separate from Cell administration and remote application
protocols. `cell peer stream` exposes a configured raw application protocol
through stdin and stdout. `request` uses length-prefixed frames instead.
Neither interface replays a dispatched operation after transport failure.

Default streams have a 300-second absolute deadline and a shared read/write
budget of 256 MiB. Frames are limited to 1 MiB. Configure tighter budgets through
`limits`; `inspect` reports the accepted settings. `Ctrl-C` collects the peer's
owned network tasks and removes its private socket. Restart requires the
existing private identity file. It never creates a replacement implicitly.

`limits.bulk_bytes_per_second` bounds aggregate reads and writes on application
and bulk management streams. Its default is 8 MiB per second, with a 20 ms
allowance and no accumulated idle burst. Protected control streams bypass this
allowance. Gossip has separate message and validation limits.

An embedding application can set `management.priority_protocols` to protect
selected management protocols. `limits.management_reserved` leaves two of the
eight management stream permits available to those protocols by default.
Bulk management traffic uses the remaining permits. Protected outgoing opens
can wait within a bounded queue and their absolute operation deadline.
Inspection reports `active_streams` and `waiting_control_opens`.

With priority enabled, the runtime also reserves connection capacity for peers
authorized for those protocols and their configured relays. Global connection
and handshake limits still apply. Application-only peers cannot use that
reserved capacity. This reservation does not grant operation authority.

The private application API uses `peer.sock`. Priority profiles additionally
bind `control.sock` with an independent client limit. The control interface
accepts protected protocol opens, inspection, and revocation. Application
subscribers and incomplete application requests cannot occupy its client pool.
Cell profiles protect `cell-control-v1` automatically and require at least two
reserved permits. Artifact chunks and attachment or workspace upgrades use the
separate, non-priority `cell-bulk-v1` protocol; the receiver rejects either
traffic class on the other's protocol. The host connector uses the private
control interface only for protected requests. Shutdown collects both client
pools and removes both sockets.

Inspection also reports `memory_reservation`, the host memory promised to the
peer runtime. The calculation includes capped Yamux receive windows, pending
connections, local API clients, frame buffers, queues, and gossip caches.
Connection, stream, and command limits affect this reservation. The total byte
budget of a transfer does not reserve the entire transfer in memory.

An enrolled worker includes this reservation in its capacity report. Controller
placement and local admission retain it alongside workload and helper budgets.
The controller's local worker reserves the same memory before accepting its
peer profile. Rejected profile changes preserve the previous reservation, and
daemon restart restores the reservation from the retained profile.
Controller, worker, and proxy startup requires enough available memory for the
peer reservation and host headroom. Peer networking runs inside the existing
role process and starts no helper process or VM. A profile with no application
topics disables Gossipsub. Profiles that enable gossip also reserve its per-peer
control and data queues.

### Select libp2p for an enrolled worker

Create the controller and worker peer identities before writing their profiles:

```sh
cell peer init --state-dir ./controller/peer
cell peer init --state-dir ./worker/peer
```

Use the configuration format above with each node's own listener and explicit
permissions for the other PeerId. Add the following management configuration
to both profiles:

```json
"management": {
  "domain": "auto",
  "protocols": ["cell-control-v1", "cell-bulk-v1", "cell-data-v1"]
}
```

Include those protocol names in the other peer's `protocols` permissions.
`auto` selects the enrolled cluster identity as the management domain. Keep
application protocols and topics empty when the role only carries Cell traffic.

Start the controller daemon, then use its private administrator socket:

```sh
cell --socket ./controller/api.sock cluster init --endpoint 127.0.0.1:19000 --peer-config ./controller-peer.json
cell --socket ./controller/api.sock cluster token --output ./worker-enrollment.json
cell node join --state-dir ./worker --enrollment-file ./worker-enrollment.json --peer-config ./worker-peer.json
cell worker --state-dir ./worker --libp2p-ingress --diagnostic-unjailed
```

The endpoint remains part of the cluster record. A controller that selects
libp2p does not open its TCP management listener. Worker peer ingress similarly
uses no worker TCP listener or outbound relay registration. Keep the diagnostic
flag limited to local development where jailed execution is unavailable.

Worker data streams retain TLS and existing operation authorization inside the
peer transport. The worker checks current enrollment bindings before admitting
a stream and throughout its lifetime. Revocation, expiry, or a changed binding
ends the stream. Peer data requires at least three management stream permits,
including two reserved by the worker handler for control work. The default
profile supplies eight. Full deployment and relay qualification remains tracked
in [todo.md](../todo.md).

Controller management connections retain the binding accepted by their first
authorized request. The controller rechecks that authority every two seconds,
with a two-second lookup deadline. Revocation, expiry, replacement, or an
unavailable authority check closes the connection, including an active HTTP
upgrade. Application protocols on the same peer connection remain independent.
Enrollment and binding bootstrap can finish their replies before this lease is
armed.

Worker and proxy credential recovery starts or reuses the role's peer runtime,
binds the recovered certificate, and verifies its identity before publishing
local membership. An interrupted installation retains its recovery request and
key for retry. The PeerId and execution journal remain unchanged.

### Inspect an enrolled role's networking

```sh
cell cluster networking
cell node networking --state-dir ./worker --role worker
cell node networking --state-dir ./proxy --role proxy
```

The controller command uses the selected administrator endpoint and includes
current enrolled peer bindings. The node command reads the invoking host's
enrolled worker or proxy state.

The JSON view combines selected control and data connectivity, local and
controller PeerIds, the retained enrollment binding, and live peer diagnostics.
Live diagnostics include verified direct or relayed connections, reservations,
retry schedules, resource limits, active streams, and failure counters. Inspection
does not start networking. An absent runtime is reported as unavailable.

Binding information is a local snapshot. `retained_unverified` means the saved
binding matches the local identity and credentials; it does not confirm current
controller authorization. Expired, revoked, stale, and missing bindings are
reported separately. Use the authenticated probe to check current authority.

### Update a stopped role's peer profile

Stop the controller, worker, or proxy before changing its retained profile:

```sh
cell node configure-peer --state-dir ./worker --config ./worker-peer.json
```

The command validates the profile against the retained cluster and PeerId,
checks its memory reservation, and atomically installs it. It rejects changes
while the role or its private peer API is running. Failed validation preserves
the previous profile and reservation. Restart the role to use the new profile.
Standalone peers and relays continue to read their explicit `peer run --config`
file on startup.

### Replace an enrolled role's peer key

Create the replacement identity explicitly. Add its PeerId and protocol
permissions to the profiles of the controller, participating workers and
proxies, and any relay. Apply those profile changes with the roles stopped.
Keep the old identity permitted until its active connections have closed.

With the target worker stopped, export its replacement proof and accept the
replacement through the controller's administrator API:

```sh
umask 077
cell peer init --state-dir ./worker-next-key
cell node peer-proof --state-dir ./worker --peer-state-dir ./worker-next-key > ./worker-peer-proof.json
cell --socket ./controller/api.sock cluster replace-peer --expected OLD_PEER_ID --proof ./worker-peer-proof.json
cell node activate-peer --state-dir ./worker --expected OLD_PEER_ID --peer-state-dir ./worker-next-key
cell node bind-peer --state-dir ./worker
```

Use `--role proxy` for a proxy's proof, activation, and binding commands.
Restart the role after binding succeeds. Activation installs the supplied key
and preserves the node, enrollment certificate, execution journal, and profile.
It grants no Cell authority. The controller must accept the replacement and
the new identity's binding before normal operations can resume.

Activation records its intent before atomically replacing the private identity.
If interrupted, repeat the same command with the same expected and replacement
identities. Startup rejects the old key while that activation is pending.
Retain the replacement identity directory until activation succeeds.

### Select peer transport for proxies

Enroll each proxy with its own state directory, persistent peer identity, and
proxy-role grant. Its profile needs controller control permission and worker
data permission. Authorize its PeerId for data on each participating worker.

```sh
cell proxy join --state-dir ./proxy --enrollment-file ./proxy-enrollment.json --peer-config ./proxy-peer.json
cell proxy relay --state-dir ./proxy --libp2p-ingress
```

Peer attachment ingress advertises the enrolled PeerId instead of a TCP
endpoint. TCP remains an explicit choice through `--listen` and `--advertise`.
The controller verifies that an advertised peer belongs to that enrolled proxy.
Peer-key replacement also requires a new proxy process generation.

Delegated clients use the selected daemon's private, versioned peer-data
upgrade. This works through local Unix or SSH administration without copying
peer keys to the client. The daemon checks the proxy NodeId, current binding,
advertised peer destination, and process lease. TLS and operation authorization
continue to terminate at the worker.

A public service proxy uses a separate enrolled identity and state directory:

```sh
cell proxy serve --state-dir ./service-proxy --service web --publish 127.0.0.1:8080:8080
```

Its enrollment selects control transport. Controller-issued worker routes
select backend transport, including libp2p. The proxy keeps its peer runtime
running while serving application requests and collects it during shutdown.
