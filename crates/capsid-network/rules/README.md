# Network rules

`capsid-network` embeds the nftables templates and the numeric budget in this directory at compile time (`src/policy.rs`).
Before loading a template, it replaces each `@CAPSID_<NAME>@` placeholder with a value from [limits.json](limits.json) or the lease.

## Files

[blocked4.nft](../../capsid-attempt/rules/blocked4.nft), in `capsid-attempt`, defines one destination set shared by instance and node filtering.
Its private, shared, loopback, link-local, documentation, benchmarking, reserved, and protocol-assignment ranges follow the [IANA special-purpose registry](https://www.iana.org/assignments/iana-ipv4-special-registry/), and it also denies multicast.
Whole protocol-assignment and deprecated relay ranges are denied, including their more specific exceptions; the set does not implement every exception in the registry.

[egress.nft](egress.nft) is the per-instance policy.
It rejects incorrect source IPs and MACs, IPv6 frames, private destinations, and explicit protected destinations.
A guest reaches namespace-local services only through the gateway DNS port.
Forwarding is limited to the uplink and conntrack replies, and NAT translates the guest address to the namespace's uplink address.

The runtime appends fragments to it: [egress-protected.nft](egress-protected.nft) lists protected node addresses, [egress-proxy.nft](egress-proxy.nft) admits a brokered guest to the egress proxy, and [egress-services.nft](egress-services.nft) redirects private service addresses to the private gateway.
[private.nft](private.nft) is the policy for an instance without public egress, and [private-proxy.nft](private-proxy.nft) admits a restricted guest to the egress proxy.

[node.nft](node.nft) is the node-side table for one instance uplink, and [protection.nft](protection.nft) replaces the protected node addresses in it.
The table name starts with `capsid_`, and its `lease4` and `protected4` sets hold the uplink address and the protected node addresses; `src/policy.rs` names them for the ownership checks.

[limits.json](limits.json) bounds active flows, new-flow churn, packets and bursts for each MiB a second of the instance's network speed, and the DNS forwarder's workers, address space, and descriptors.

## Why the node checks destinations twice

The node rules validate each uplink source, reject traffic into node services and other instance uplinks, and check the forwarded destination after NAT.
Without the second check, a public address accepted in the instance namespace could be rewritten by node NAT to a private address such as `10.0.0.1`, and every guest could reach that private service.
The node filter therefore checks the rewritten destination before conntrack acceptance.
The [nftables hook documentation](https://wiki.nftables.org/wiki-nftables/index.php/Configuring_chains) describes where routing and filtering occur; [NAT chains](<https://wiki.nftables.org/wiki-nftables/index.php/Performing_Network_Address_Translation_(NAT)>) see only the first packet of a flow and cannot replace filtering.

Node hooks are scoped to interfaces Capsid owns, and no rule flushes a ruleset or changes another owner's table.
