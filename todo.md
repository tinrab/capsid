# Standalone reverse tunnels — implemented

Expose a local HTTP application or a declared Cell instance port through an
owned relay. The connector opens an authenticated outbound connection, so the
application can stay behind NAT without enrolling its machine as a worker.

Build HTTP and WebSocket forwarding with private access by default. Keep the
relay and connector usable without KVM, guest images, or a cluster controller.
Focus this milestone on the feature and its CLI workflow.

The previous shared-workspace milestone is complete. Its
[summary](.artifacts/workspaces/final-summary.json) retains the implementation
and verification evidence. The broader tunnel direction is in
[plan.md](plan.md#reverse-tunnels-through-an-owned-server).

## Keep the development setup small

Use ordinary host processes for the relay, connector, and upstream application.
Add one VM when implementing Cell instance targets. Reuse prepared guest assets.
Builders and stopping VMs count toward the existing three-VMM ceiling.

Use four Cargo jobs inside `nix develop` and run Python tools through `uv`.
Keep at least 20 GiB of disk headroom and preserve unrelated artifacts. External
servers, DNS provisioning, packaging, and distribution are outside this local
development milestone.

## 1. Forward a local HTTP application through a standalone relay

Complete one usable path first: a browser reaches a private relay endpoint,
and the connector forwards the request to an explicitly selected local service.

- [x] Add a standalone serving mode under `cell proxy` with its own state directory, connector identities, and durable route registry.
- [x] Add `cell tunnel http` to connect to the relay and register a local HTTP destination.
- [x] Reuse the existing TLS, authenticated stream, connection-limit, and multiplexing code where it fits. Give standalone connectors identities independent of worker enrollment.
- [x] Separate the application-facing listener from connector registration and administrative operations.
- [x] Route requests by a configured hostname and preserve application paths and query strings. Use operator-provided names and certificates.
- [x] Stream request and response bodies with backpressure. Support uploads, streaming responses, and ordinary application headers without buffering entire bodies.
- [x] Print the endpoint URL and current connection state when the tunnel starts. Keep the connector in the foreground by default.

The existing relay in
[cell/src/cluster/proxy/relay](cell/src/cluster/proxy/relay.rs) uses controller
route snapshots and enrolled workers. Standalone mode must own its route and
connector state independently. Share suitable transport code from
[cell/src/cluster/outbound](cell/src/cluster/outbound/multiplex.rs).

## 2. Make access private by default

Connector authentication grants permission to register a destination. Visitor
authentication grants permission to use an endpoint. Keep those credentials
and permissions separate.

- [x] Issue revocable connector credentials scoped to their owner and permitted routes. Keep credential creation under relay-operator control.
- [x] Require visitor authentication for every new route. Start with per-route access credentials and a browser login that issues a short-lived session cookie.
- [x] Make the same visitor session work for HTTP requests and WebSocket handshakes. Keep credentials out of URLs, logs, and forwarded application requests.
- [x] Add an explicit `--public` option for intentionally anonymous endpoints. Public visitor access must still require an authenticated connector.
- [x] Bind each route to a stable owner, connector, and registered destination. Reject route takeover and conflicting registrations.
- [x] Resolve and connect to the upstream on the connector machine. Visitors must never choose an upstream address through headers, URLs, or request bodies.
- [x] Use TLS for connector traffic and externally reachable visitor endpoints. Allow explicit loopback-only HTTP for local development.

Reuse the project's authorization and credential primitives. Keep the daemon
socket, administrative API, and host SSH outside automatically available tunnel
targets. The relay terminates visitor TLS and can read application traffic.

## 3. Expose a declared Cell instance port

Add the Cell destination after local HTTP forwarding works. Keep local-address
and instance selection explicit in the CLI.

- [x] Add mutually exclusive `--local` and `--instance` destinations. Require a declared guest port for an instance target.
- [x] Reuse [declared-port forwarding](cell-cli/src/forward.rs) and the existing authorized attachment path for Cell instances.
- [x] Bind each active stream to its selected instance and attempt. Close the stream when that attempt ends.
- [x] Resolve the current authorized instance attempt for new connections. Report unavailable instances and undeclared ports clearly.
- [x] Keep `--local` tied to the invoking machine. Resolve an instance's Cell context when creating its route, independently of the relay address.

The hostname is reserved by the relay operator. The connector uses the issued
credential file; the relay address selects the connector listener:

```sh
cell tunnel http --relay https://relay.example.com --credential connector.json --local 127.0.0.1:3000
cell --context dev tunnel http --relay https://relay.example.com --credential connector.json --instance web --port 80
cell tunnel http --relay https://relay.example.com --credential connector.json --local 127.0.0.1:3000 --public
```

## 4. Forward WebSockets and handle long-lived connections

- [x] Forward WebSocket upgrades after route and visitor authorization. Relay frames in both directions without interpreting application messages.
- [x] Propagate cancellation, connection closure, and upstream failure to both sides. Release each stream's resources when forwarding ends.
- [x] Set finite handshake, upstream-connect, and idle deadlines. Bound concurrent streams and per-stream buffers, and apply configurable bandwidth limits.
- [x] Reserve capacity for control traffic so active application streams cannot prevent tunnel stop or credential revocation.
- [x] Return a clear unavailable response when the connector is offline. Fail interrupted streams visibly and leave application-request retry decisions to clients.

Keep the current transport. HTTP and WebSocket forwarding do not require a new
peer-discovery system, VPN, or guest-network backend.

## 5. Manage tunnel ownership and reconnect

- [x] Give tunnels stable IDs and optional names. Persist route ownership and desired state while keeping live streams ephemeral.
- [x] Add `cell tunnel ls`, `inspect`, and `stop` with JSON output for scripts.
- [x] Show the endpoint, destination, access mode, connector state, active streams, transferred bytes, and a useful last error.
- [x] Reconnect with bounded backoff after connection loss. Fence superseded connector sessions and require the relay to acknowledge registration before reporting the route ready.
- [x] Preserve route ownership across relay restart. Admit new streams only after authenticated re-registration, and never replay interrupted requests automatically.
- [x] Revoke access and close active streams when a route stops or its connector credentials are revoked. Keep the application running independently.
- [x] Report rejected credentials, route conflicts, offline connectors, unavailable upstreams, and resource limits distinctly. Keep access credentials and application payloads out of diagnostics.

The milestone is complete when the CLI can expose a local web application and a
Cell instance, authorize browser access, carry WebSockets, recover new
connections after a disconnect, and stop a tunnel without stopping its
application. Use the normal development commands in [justfile](justfile) and
follow [RUST_STYLE_GUIDE.md](RUST_STYLE_GUIDE.md) while implementing it.

## Local workflow

Reserve a hostname and write separate connector and visitor credentials:

```sh
cell proxy tunnel-issue --state-dir /tmp/cell-tunnel-relay --owner dev \
  --hostname app.localhost --credential connector.json --visitor visitor.json
cell proxy tunnel-serve --state-dir /tmp/cell-tunnel-relay \
  --applications 127.0.0.1:8080 --connectors 127.0.0.1:8443 --insecure-loopback
```

In another terminal, publish the application:

```sh
cell tunnel http --relay http://127.0.0.1:8443 --insecure-loopback \
  --credential connector.json --local 127.0.0.1:3000
```

Open the printed application URL and sign in with the `access` value from
`visitor.json`. Programmatic clients can use `X-Cell-Tunnel-Access`. The relay
removes that header and its session cookie before forwarding. Browser sessions
last one hour. TLS listeners use `--certificate` and `--key`; connectors accept
`--ca` for operator-provided trust roots and otherwise use system roots.

Use `cell tunnel ls`, `inspect`, or `stop` with the same connection options;
add `--json` for scripts. Stopping disables the retained route. Interrupting the
connector leaves the route available for a later authenticated reconnect.
Use `cell proxy tunnel-revoke --state-dir DIR --id ID` to revoke its credential.

Verification covered local HTTP, TLS, browser sessions, WebSockets, streamed
uploads and responses, bandwidth pacing, idle and stalled-client cleanup,
full-capacity control operations, reconnect, superseded sessions, stop, and
revocation. One 128 MiB VM covered declared-port validation, attempt closure,
and forwarding after instance restart. The implementation and current-run
evidence are recorded in [the tunnel summary](.artifacts/tunnels/summary.json).
Strict workspace lint, workspace tests, and the normal CLI build pass.

## Keep later work separate

Defer managed relay hosting, automatic DNS and certificate provisioning,
arbitrary TCP and UDP publication, relay high availability, and fleet-wide
routing. The first implementation uses one explicitly selected owned relay.

After this milestone, revisit session checkpoint and restore, workload
autoscaling, and alternative runtimes according to actual usage. Keep libp2p,
replicated storage, controller HA, large concurrency targets, and long soaks
outside this plan.
