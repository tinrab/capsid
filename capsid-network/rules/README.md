# Egress policy proof

This directory contains the shared destination ranges, compiled numeric budget, and policy template embedded by the runtime. The driver renders numeric placeholders from `limits.json` before loading the policy. test_egress_network.py exercises packet-level cases through real Firecracker VMs. [test_egress.py](../../scripts/test_egress.py) separately exercises the integrated CLI.

## Run the proof

```sh
nix develop
uv run --no-project scripts/test_egress_network.py --report-dir /tmp/capsid-egress-network
```

Choose a fresh report directory. The driver creates a new user and network namespace automatically. It requires working unprivileged namespaces and access to `/dev/kvm` and `/dev/net/tun`. It never requests root on the host. Network setup refuses to run unless the new namespace initially contains only loopback. The caller's network namespace and interface identities are checked again after the run.

The fixture creates an external-service namespace, a simulated compute-node router, and two VM namespaces. Each VM namespace has its own TAP, DNS fixture, and veth uplink. The VMs deliberately use the same guest address, gateway, and MAC. Firecracker supports TAP networking and documents namespaced NAT as an option for guests with overlapping addresses. See [the pinned network setup guide](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/docs/network-setup.md).

Each guest runs the trusted static BusyBox [probe](../../guest/egress-init) from a shared read-only disk. The host builds that disk from repository-owned files, never by mounting or extracting an application image. The services use public and protected addresses inside the disposable test network. No request goes to those addresses on the actual internet.

## Policy and observations

[blocked4.nft](../../capsid-attempt/rules/blocked4.nft) defines one destination set shared by instance and node filtering. Its private, shared, loopback, link-local, documentation, benchmarking, reserved, and protocol-assignment ranges follow the [IANA special-purpose registry](https://www.iana.org/assignments/iana-ipv4-special-registry/). It also denies multicast. Whole protocol-assignment and deprecated relay ranges are deliberately denied, including their more specific exceptions. This is an explicit conservative policy, not a claim to implement every exception in the registry.

[egress.nft](egress.nft) is the per-instance policy. The driver prepends the shared definitions and installs the transaction while the TAP is down. It populates protected public destinations before enabling the TAP. Filtering rejects incorrect source IPs and MACs, IPv6 frames, private destinations, and explicit protected destinations. Guest access to namespace-local services is limited to the gateway DNS port. Forwarding is restricted to the uplink and conntrack replies. NAT translates the guest address to its namespace's uplink address.

The runtime appends small fragments to it: [egress-protected.nft](egress-protected.nft) lists protected node addresses, [egress-proxy.nft](egress-proxy.nft) admits a brokered guest to the egress proxy, and [egress-services.nft](egress-services.nft) redirects private service addresses to the private gateway.
[private.nft](private.nft) is the policy for an instance without public egress, and [private-proxy.nft](private-proxy.nft) admits a restricted guest to the egress proxy.
[node.nft](node.nft) is the node-side table for one instance uplink, and [protection.nft](protection.nft) replaces the protected node addresses in it.

The node rules in the driver validate each uplink source, reject traffic into node services and other VM uplinks, check actual forwarded destinations, and apply a second NAT toward the external service. Node hooks are scoped to fixture-owned interfaces. No rule flushes a ruleset or changes another owner's table.

The second destination check is necessary. A regression first accepted a public address in the instance namespace, then the simulated node rewrote it to `10.0.0.1`. Both guests reached that private service. The corrected node filter checks the rewritten destination before conntrack acceptance. The final test checks the node's denial counter as well as the absence of private-service requests. The [nftables hook documentation](https://wiki.nftables.org/wiki-nftables/index.php/Configuring_chains) describes where routing and filtering occur; [NAT chains](<https://wiki.nftables.org/wiki-nftables/index.php/Performing_Network_Address_Translation_(NAT)>) only see the first packet of a flow and must not replace filtering.

Every denied service has a successful trusted positive control before the guest probes. The DNS fixture deliberately returns a private A record, so the test checks the resulting connection rather than treating successful DNS resolution as permission. It is a bounded deterministic UDP fixture, not the production resolver. Server logs and nftables counters verify the traffic that actually crossed each boundary. Both VMs must finish, leave the probe disk unchanged, and release their namespaces. The driver waits for actual veth removal because kernel namespace destruction can complete after its owner process exits.

## Runtime integration and remaining qualification

The runtime now persists public and disabled egress policies on real run requests and resolved instances. New CLI runs default to public egress. Older records retain isolated configuration and retries cannot expand their policy. With disabled egress, the runtime omits the NIC and keeps exec and TCP publication available over vsock.

The supervisor owns a durable lease, subnet reservation, namespace, and bounded DNS forwarder. Uplinks use non-overlapping allocated subnets and attempt-derived interface and table names. The node interface receives its ownership alias inside the private namespace before moving to the node. The supervisor pins the private namespace during explicit cleanup to prevent a kernel teardown race. Ownership survives controller loss. The worker collects orphan network resources after VMM termination. The runtime repeats destination filtering after node NAT, discovers node IPv4 addresses, and accepts explicit protected endpoints. Supervisor snapshot protocol 2 persists a `starting` transition before VMM spawn. Earlier setup failures can be collected safely; an unconfirmed spawn retains uncertain execution. The fault suite exercises eight setup and four cleanup boundaries and foreign ownership collisions.

A bounded dnsmasq forwarder and managed guest resolver file provide application DNS, including upstream TCP retry. A dedicated PID namespace ties its eight TCP workers to the supervisor's lifetime. test_egress_dns.py exercises truncated answers, caching, 64 concurrent UDP queries, stalled TCP clients, recovery, and termination under load. The public smoke exercises real internet HTTP and certificate-verified TLS through a disposable node with an outer slirp4netns uplink. The compiled budget now bounds active flows, new-flow churn, packet and byte rates, and host admission. Collection removes owned NAT entries before releasing their subnet; node tables pin subnets after owner loss. Jailed host execution is deferred.
