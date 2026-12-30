# Network rules

`capsid-network` embeds the nftables templates and the numeric budget in this directory at compile time (`src/policy.rs`).
Before loading a template, it replaces each `@CAPSID_<NAME>@` placeholder with a value from [limits.json](limits.json) or the lease.

## Files

[blocked4.nft](../../capsid-attempt/rules/blocked4.nft), in `capsid-attempt`, defines one destination set shared by instance and node filtering.
Its private, shared, loopback, link-local, documentation, benchmarking, reserved, and protocol-assignment ranges follow the [IANA special-purpose registry](https://www.iana.org/assignments/iana-ipv4-special-registry/), and it also denies multicast.
Whole protocol-assignment and deprecated relay ranges are denied, including their more specific exceptions; the set does not implement every exception in the registry.

[public.nft](public.nft) is the policy of an instance that reaches public addresses directly.
It rejects incorrect source IPs and MACs, IPv6 frames, private destinations, and explicit protected destinations.
A guest reaches a namespace-local service only through the helper's DNS port.
Forwarding is limited to the uplink and conntrack replies, and NAT translates the guest address to the namespace's uplink address.
[public-protected.nft](public-protected.nft) adds the protected node addresses to it.

[closed.nft](closed.nft) is the policy of every other instance with a network.
It forwards nothing and refuses connections at once: what such a guest reaches, the helper connects for it.

Two fragments go after either of them.
[services.nft](services.nft) redirects the addresses of private services, in `198.19.0.0/16`, to the helper.
[gateway.nft](gateway.nft) does the same for `198.18.0.0/16`, whose addresses the helper's DNS server gives out for the names that an egress policy allows, so the gateway learns the name from the address.
Both ranges belong to a block that is reserved for benchmarks and never routed on the internet.

[replace.nft](replace.nft) goes before a policy, so that it takes the place of a loaded one in one transaction, as `capsid set --egress` does for an instance that runs.

[node.nft](node.nft) is the node-side table for one instance uplink, and [protection.nft](protection.nft) replaces the protected node addresses in it.
The table name starts with `capsid_`, and its `lease4` and `protected4` sets hold the uplink address and the protected node addresses; `src/policy.rs` names them for the ownership checks.

[limits.json](limits.json) bounds active flows, new-flow churn, packets and bursts for each MiB a second of the instance's network speed, and the helper's descriptors.

## Why the node checks destinations twice

The node rules validate each uplink source, reject traffic into node services and other instance uplinks, and check the forwarded destination after NAT.
Without the second check, a public address accepted in the instance namespace could be rewritten by node NAT to a private address such as `10.0.0.1`, and every guest could reach that private service.
The node filter therefore checks the rewritten destination before conntrack acceptance.
The [nftables hook documentation](https://wiki.nftables.org/wiki-nftables/index.php/Configuring_chains) describes where routing and filtering occur; [NAT chains](<https://wiki.nftables.org/wiki-nftables/index.php/Performing_Network_Address_Translation_(NAT)>) see only the first packet of a flow and cannot replace filtering.

Node hooks are scoped to interfaces Capsid owns, and no rule flushes a ruleset or changes another owner's table.
