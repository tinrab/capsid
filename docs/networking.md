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

The upstream must be public and cannot be explicitly protected. The supervisor persists its selected node settings. Existing networks survive daemon loss with the same VMM, namespace, DNS process, and port listeners. A daemon upgrade adopts existing supervisors with their original resolver, limit, and cleanup behavior. New attempts use the updated backend; upgrading the daemon does not retrofit these limits onto an existing VM. If the supervisor dies, its resolver receives a parent-death signal and the surviving VM becomes unknown. Stopping that instance confirms VMM termination before the worker collects the orphan network. Interface aliases and table ownership comments protect foreign resources during idempotent cleanup.

Real internet DNS, HTTP, and certificate-verified TLS are exercised through a disposable rootless node by `scripts/smoke_egress.py`. The flake supplies slirp4netns for that node's external link; Cell still owns each VM's TAP, filtering, NAT, and DNS. `scripts/test_egress_dns.py` separately verifies upstream TCP retry, cache behavior, UDP and TCP saturation, recovery, exec, stop, and resolver process termination. Jailed host qualification is deferred.

## Network budgets and admission

New attempts use the budget compiled from [network/limits.json](../network/limits.json). These limits apply to the egress NIC. Vsock management and published TCP streams keep their separate bounds.

| Resource | Per-instance limit |
| --- | --- |
| Active tracked flows | 1,024 |
| New flows | 128 per second, with an initial burst of 1,024 |
| Packets | 20,000 per second in each direction, with a 4,096-packet burst |
| Bytes | 8 MiB per second in each direction |
| Byte bucket capacity | 9 MiB, including the 1 MiB extra burst |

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
