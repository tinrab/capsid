# TCP publication verification

This page records successive diagnostic networking increments. The current runtime uses controller schema 5, worker journal schema 2, supervisor snapshots 2, and trusted guest bundle 6. Earlier reports retain the versions and artifacts actually tested. The latest results include real-internet access, interrupted cleanup, DNS pressure, per-instance traffic budgets, source ownership, and shared memory admission. Jailed host qualification is deferred.

## Results

| Report                             | Result          | Checks |
| ---------------------------------- | --------------- | -----: |
| `/tmp/cell-publications-ns-3`      | diagnostic_pass |     14 |
| `/tmp/cell-public-nginx-4`         | diagnostic_pass |      5 |
| `/tmp/cell-publication-versions-2` | pass            |      4 |

All three use host executable SHA-256 `278387bbc334c99a9a15eb6385791b970c449ad48d6e117b38f1951a045676d9`. The older executable is `ffbc18e19dbd694e887c48d8c4859393c14e3fe0f072e10ecda18366095bd479`, whose actual schema-3 daemon rejects controller schema 4. The new client also refuses that daemon's missing forwarding capability before acquisition or instance creation.

The local suite covers validation before acquisition, loopback exposure, explicit wildcard exposure, directional TCP close, a 2 MiB response, controller restart, undeclared-port rejection, bounded connection exhaustion with responsive exec, recovery of connection capacity, binding conflict rollback before VMM creation, two independent instances, stop and listener release, unknown outcome after VMM loss, and absent guest capability rejection. It also checks human-readable port display and its removal after stop. External-address checks run in an isolated network namespace with a dummy address, leaving host interfaces and firewall rules untouched.

The public smoke cold-runs `docker.io/library/nginx@sha256:892bb2152464f0c5d8972593a5f5afaf8054552580b699d95f8ff4af08c2d33d`. Its selected Linux amd64 manifest is `sha256:138af827713b7671ef4ee2deea73bc6f08ae265130ce350307e3e7b52cd4b51b`. The run took 33.860 seconds from cold submission through preparation and launch on this machine. HTTP returns `200`, server `nginx/1.31.7`, and 896 bytes with SHA-256 `201cd1bf3d32e7f5fd8aa22c6de5370852fe03fb654ee22d345dd82f16a246a0`. Access logs reach `cell logs`. The test retains the same live HTTP socket across controller loss and restart and verifies unchanged supervisor and VMM identities. Stop, removal, and prune release the listener and leave cache usage at zero.

## Guest artifacts and versions

The VM reports capture trusted bundle schema 5, application management and builder control protocol 2, TCP forwarding version 1, prepared metadata 2, and recipe `cell-builder-0.1.0/umoci-0.6.0/ext4-5`.

| Artifact            | SHA-256                                                            |
| ------------------- | ------------------------------------------------------------------ |
| Kernel              | `c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92` |
| Builder             | `abdc7ea5aa8a0976e686dee924746fb14c179073f67a2afd4e9dddbef74e2aea` |
| Application runtime | `504b66e550416a332b2abe38d39ea00d0770005aeff3e019fafa36b70629df54` |

The guest runtime now supplies `/dev/fd`, `/dev/stdin`, `/dev/stdout`, and `/dev/stderr` aliases. The real Nginx run exposed missing stdout logs before this correction. Two earlier publication runs also exposed transport half-close truncation and listeners surviving the stopped observation. The framed relay and close-before-observation fixes are exercised by the passing tests above. Failed reports are retained separately and do not count as acceptance.

All 61 workspace tests pass in `/tmp/cell-tcp-rust-5.log`. Clippy with warnings denied passes in `/tmp/cell-tcp-clippy-3.log`. The normal executable was rebuilt after all-feature tests. Earlier regression reports cover images, prepared CLI, automatic acquisition, and creation retries: `/tmp/cell-tcp-images-1` has 19 checks, `/tmp/cell-tcp-cli-1` has 17, `/tmp/cell-tcp-auto-runs-1` has 11, and `/tmp/cell-tcp-run-retries-1` has 18. Those use host executable `673bec8ccc6e31058b2191be48a6e5579397f1d5adb41d88888b4303a1317ef3`; the final host edit only adds the human-readable port column. `/tmp/cell-tcp-auto-runs-faults-1` passes 18 checks with fault executable `67127c5d5684ea4b8d2876e4144a5daa334acfa185b18ea7cd3cdb813f9f21bc`.

## Reproduce

Enter `nix develop`, build `cargo build -p cell-cli --locked`, and build the current guests and OCI fixture with `scripts/build_fixture.py`, `scripts/build_builder.py`, and `scripts/build_oci_fixture.py` through `uv run --no-project`. Use fresh report directories:

```sh
uv run --no-project scripts/test_publications.py --diagnostic-unjailed --report-dir /tmp/cell-publications
uv run --no-project scripts/smoke_publish.py --diagnostic-unjailed --report-dir /tmp/cell-nginx
```

To test explicit external exposure safely:

```sh
export CELL_TEST_HOST_NETNS="$(readlink /proc/self/ns/net)"
unshare --user --map-root-user --net bash -c '
  set -eu
  ip link set lo up
  ip link add cell-test type dummy
  ip address add 192.0.2.1/24 dev cell-test
  ip link set cell-test up
  uv run --no-project scripts/test_publications.py --external-address 192.0.2.1 --diagnostic-unjailed --report-dir /tmp/cell-publications-external
'
```

The old-daemon test requires a real executable built before this change:

```sh
uv run --no-project scripts/test_publication_versions.py --older /path/to/schema-3/cell --report-dir /tmp/cell-publication-versions
```

The publication limits are 16 bindings and 16 simultaneous forwarding connections per instance, two-second handshakes, and five-minute idle connections. UDP and IPv6 publication are unsupported. The publication suites above booted guests without NICs. See [the current networking contract](../docs/networking.md) and [remaining work](../docs/networking.md).

## Egress packet-policy proof

`/tmp/cell-egress-network-6/report.json` records 23 passing diagnostic checks in 16.888 seconds. Two real Firecracker VMs use independent network namespaces and the same guest IP and MAC. Their packets cross TAP, per-namespace filtering and NAT, node filtering and NAT, and a separate external-service namespace. Every denied service has a successful trusted positive control before guest probing.

Both guests fetch public HTTP by address and DNS name. A deliberately private DNS answer cannot bypass destination filtering. Metadata, private LAN, reserved, node-management, explicit protected public endpoints, and the other VM's uplink are denied. Incorrect source IPs and MACs and IPv6 frames hit named drop counters. Each VM then successfully fetches public HTTP again. External server logs contain exactly six allowed requests and observe node NAT address `192.0.2.254`. The shared probe disk remains unchanged. All VMMs and fixture services are reaped, owned veths disappear, and the caller's network namespace and interface identities remain unchanged. A separate process-table inspection finds no live Cell fixture processes.

The test exposed a destination-rewrite bypass before correction. In `/tmp/cell-egress-network-4/http.jsonl`, each guest reaches actual destination `10.0.0.1` through requested public destination `93.184.216.36`. The corrected node filter repeats destination checks after node DNAT and before accepting tracked traffic. In the final report, its `post_dnat_denied` counter is 2. Both namespaces also record positive source-IP, source-MAC, IPv6, denied-destination, allowed-forwarding, and DNS counters. The canonical destination ranges in `network/blocked4.nft` are shared by both filtering transactions.

Final source and artifact identities are:

| Input                 | SHA-256                                                            |
| --------------------- | ------------------------------------------------------------------ |
| Driver                | `e70c9b8eb719a438ca5e6149ed72719870051f2d9cd78416db8cbdfe75c5eca5` |
| Guest probe init      | `c01855433d2b3587ff7ddcd4081b8793211822da33c73295c35c371f055f796b` |
| Instance policy       | `12f0c35db9e710faca24a54a82fbf81ab6db623717338abc45740d959211dfcb` |
| Shared blocked ranges | `4625ebb8b8e2501e44e7dd67e54dc7557cbf9c81ddcbd3b11d3fc116f7acddc6` |
| Probe disk            | `924a43cdfcb8cfe151cd5fa9e2cbefd91747ac6d932b4f7c151aab96956c1db9` |
| Static BusyBox        | `bf6a3b7da9cd01156a873d6254e9599b4071d1577095ad23cdaa8a676aec936f` |
| Firecracker           | `99ad0f5cd0514a88aad0e9ae8cfdb3cc3b4ab9d190e1194602406c786b5de7a5` |

The kernel matches the pinned kernel above. Tools are Firecracker 1.17.0, nftables 1.1.7, iproute2 7.1.0, and libbpf 1.7.0 on Linux 6.18.56. The driver records tool versions, hashes, complete installed rules and counters, guest console output, service logs, and final interface state. Earlier failed reports are retained as failure evidence. The first run used an unsupported BusyBox neighbor-mutation command; the trusted probe now uses its supported static ARP command. The second run passed packet checks but inspected links before asynchronous namespace teardown completed. The driver now waits for actual removal within a deadline.

Reproduce through `nix develop -c uv run --no-project scripts/test_egress_network.py --report-dir /tmp/cell-egress-network`. The [policy explanation](../network/README.md) describes the setup and remaining integration work. This is a disposable-network proof. It does not test actual internet access, a production resolver, runtime network ownership recovery, egress CLI modes, or the jailed path. No production Rust or ordinary guest-runtime artifacts change in this proof.

## Integrated egress, DNS, and recovery

These reports used the earlier single-process resolver. [DNS concurrency and resolver lifetime](#dns-concurrency-and-resolver-lifetime) records the later resolver.

The CLI now defaults to public egress. `--egress none` omits the NIC, and `CELL_EGRESS` can select the client default. Legacy API and stored input without the field remain isolated. New run requests persist the chosen policy, and retries cannot change it. The controller uses schema 5; the trusted bundle uses schema 6 with egress capability 1. Application RPC, builder RPC, and prepared metadata remain version 2.

The independent supervisor reserves an uplink, writes an immutable ownership lease, enters a private namespace, and installs filtering and NAT before spawning Firecracker. It owns a single-process dnsmasq 2.93 forwarder with a public upstream and no ambient host resolver settings. Managed guest DNS replaces the resolver file atomically without following its leaf symlink or modifying a linked image file. Supervisor loss sends a parent-death signal to DNS, leaves the surviving VM unknown, and permits worker collection only after VMM termination. Interface aliases, table ownership comments, namespace identity, and PID start times constrain cleanup.

| Report                               | Result          | Checks |
| ------------------------------------ | --------------- | -----: |
| `/tmp/cell-egress-runtime-7`         | diagnostic_pass |     12 |
| `/tmp/cell-egress-images-1`          | diagnostic_pass |     19 |
| `/tmp/cell-egress-versions-2`        | pass            |      4 |
| `/tmp/cell-egress-packets-1`         | diagnostic_pass |     23 |
| `/tmp/cell-egress-publications-ns-1` | diagnostic_pass |     14 |
| `/tmp/cell-egress-auto-runs-1`       | diagnostic_pass |     11 |

The final runtime, image, and version reports use host executable SHA-256 `d798285634e0d3444c560bced90b88ac4b5ccc825ffda48fc9215b7a3e15f4a3`. The earlier publication and acquisition regressions use `22162c3a5d00f3012371615f32097b859376188bc0674dedf9a0a6a7753da922`. The subsequent host change explicitly assigns the TAP to the VMM's execution UID. The final runtime suite exercises that change. Its driver hash is `2161ba5b9a58d78333dddecb05f56a33f54fda7c91cea143b89392a50f39a8e0`. Its captured guest bundle matches the current bundle exactly.

The final runtime suite verifies default public egress, managed resolver configuration, HTTP by public IP and name, and a real DNS TCP response. It records `nslookup` returning `10.0.0.1` before denying the private-name connection. It also denies direct private addresses, metadata, node management, explicit protected public endpoints, and the host-DNAT route to a private service. Exec and TCP publication remain usable. Daemon restart and creation retry preserve the original supervisor, VMM, and network lease. Concurrent public instances reserve distinct uplinks. Isolated instances have no NIC or lease. Killing a supervisor kills its DNS service, preserves an unknown application outcome, and leaves its VMM live until stop. Stop and removal release resolvers, interfaces, tables, and listeners. Service positive controls and final server logs distinguish actual denials from missing endpoints.

The version suite uses the real schema-4 executable `278387bbc334c99a9a15eb6385791b970c449ad48d6e117b38f1951a045676d9`. The new client refuses its absent egress capability before source acquisition or instance creation. The new controller upgrades schema 4 to 5; the old executable refuses schema 5; the current daemon then reopens it. Acceptance scripts now derive the current controller schema from its Rust constant rather than repeating migration numbers.

Final application-bundle artifacts are:

| Artifact            | SHA-256                                                            |
| ------------------- | ------------------------------------------------------------------ |
| Kernel              | `c16288854c798ded46c45b3ccab4bc85b8041552ab50f899fecbad550a641e92` |
| Builder             | `1e50cb7ecea75defa346ecc5ee6e2a9fd10f6b53c5e0db998c6f346bfda7b805` |
| Application runtime | `653cfcc02876149d1caf172c93ecf79b9415a6566c8e561bdd0d4eb505e2301e` |

All 64 Rust tests pass in `/tmp/cell-egress-rust-6.log`. Clippy with warnings denied passes in `/tmp/cell-egress-clippy-4.log`. The normal executable was rebuilt after all-feature checks. Rust formatting, Nix formatting, Python syntax, and whitespace checks pass. Earlier failed runtime reports are retained separately. The first fixture had invalid nftables syntax; the second rejected dnsmasq's EDNS extension. The corrected DNS fixture accepts case-insensitive questions and excludes additional records from the returned question. Resolver startup and failures now retain bounded diagnostic output.

Reproduce with fresh report directories after building the host, bundle, and local OCI fixture:

```sh
nix develop
cargo build -p cell-cli --locked
uv run --no-project scripts/build_builder.py
uv run --no-project scripts/build_oci_fixture.py
uv run --no-project scripts/test_egress.py --report-dir /tmp/cell-egress-runtime
uv run --no-project scripts/test_egress_network.py --report-dir /tmp/cell-egress-packets
uv run --no-project scripts/test_publication_versions.py --older /path/to/schema-4/cell --older-schema 4 --capability egress --report-dir /tmp/cell-egress-versions
```

Both egress drivers create disposable user and network namespaces automatically. Their HTTP, DNS, private, and metadata endpoints belong to the fixture. These fixture reports prove real VM networking and CLI integration. The later reports below add actual internet access, setup and cleanup interruption, and foreign-resource protection. No phase or release is closed by these results.

## Real internet and network interruption recovery

The following reports were produced after the interface ownership correction. Normal and fault executables differ only by the checkpoint feature.

| Report                                | Result          | Checks |
| ------------------------------------- | --------------- | -----: |
| `/tmp/cell-real-egress-5`             | diagnostic_pass |      8 |
| `/tmp/cell-network-faults-10`         | diagnostic_pass |     15 |
| `/tmp/cell-network-upgrade-live-3`    | diagnostic_pass |     12 |
| `/tmp/cell-network-versions-3`        | pass            |      6 |
| `/tmp/cell-network-worker-versions-3` | pass            |      4 |

| Input                           | SHA-256                                                            |
| ------------------------------- | ------------------------------------------------------------------ |
| Normal executable               | `5f663b468ec1fc93998200f97a49e29d588eaaf20784ec087978a98176987506` |
| Fault executable                | `080ca747f1bf33ac790f371377fad0d3705092375e797cace1394b8f9052d9c2` |
| Internet smoke driver           | `ecf4b7c0e0ba2d460f15211ee401a1930180be8eb972c2bd439c9a978c3d573a` |
| Guest internet probe            | `0ca33d6ab85b5eb4cb9f7428260322102ca84f514e22632432bbc675236ededf` |
| Disposable internet node driver | `f55fddffa4e0f72044537724ef6d77c72a67516c8451f2e7a51aa60ff2953b9a` |
| Network fault driver            | `06751c14984fed5a107142f5df5846f186e246cf5b76af0c7ec7b321be01d31d` |
| Upgrade and runtime driver      | `10140df347be634b936e33ba4c201a6d533c6fc06d278960c735bcb2042ade99` |

All VM reports capture the same schema-6 guest bundle and kernel, builder, and application runtime hashes recorded in the preceding section. The host is Linux 6.18.56. The flake supplies slirp4netns 1.3.5 with libslirp 4.9.5, SHA-256 `64ec156c4ce42b8040a46bf808de53feb2c521436eadc0d15c793fb6b0d3cb33`.

The internet smoke starts a fresh disposable compute node, then cold-runs `docker.io/library/python@sha256:2d9aefe2fef018a7eb2c13064c89c71929800fd2e5dccdbf52ea5da5bb8d929a` through one ordinary detached run request. Resolution, acquisition, VM-only preparation, and launch take 28.293 seconds. The image supplies Python 3.13.16; the VM has one vCPU, 256 MiB RAM, and a 64 MiB writable disk. Running that cached image with disabled egress takes 3.898 seconds. These are single observations while other acceptance suites also ran, not a launch-performance benchmark.

Inside the VM, the probe resolves `example.com`, fetches plaintext HTTP, and verifies HTTPS certificates and the hostname with Python's default trust store. Both HTTP requests return `200` with 577 bytes and body SHA-256 `25ddf2c883e0d1958ea971d279a7e4f0fd446724ee3db7db19dadabd4a62e484`. HTTPS uses TLS 1.3 and `TLS_AES_256_GCM_SHA384`, with certificate SHA-256 `85ca6ab068e9bcce88b6c4aa3c47f7d17228134a457f870d3800e6223a0df07a`. An empty trust store rejects the same certificate chain. After daemon loss, the same supervisor, VM, and network lease pass the probe again. The cached isolated run has no NIC and returns `ENETUNREACH` for a public connection. Stop, removal, and prune leave no owned node interface or table and zero cache usage.

slirp4netns supplies only the disposable node's external link. Cell still configures real kernel namespaces, TAP, filtering, NAT, and DNS for the application VM. The node wrapper verifies that the caller's network namespace, interface identities, and resolver-file contents remain unchanged. The node uses a private mount namespace for its own resolver configuration. See the [slirp4netns manual](https://github.com/rootless-containers/slirp4netns/blob/master/slirp4netns.1.md) for the namespace paths, readiness descriptors, and disabled host-loopback and DNS options used by the wrapper.

The fault suite kills actual supervisors at eight setup points: reservation, namespace creation, private veth creation, ownership tagging, movement into the node, node policy, instance policy, and resolver readiness. It also interrupts three cleanup points: resolver termination, link deletion, and table deletion. Every case preserves its attempt, releases the abstract socket subnet reservation, and converges through repeated worker collection. Setup retries return an unknown creation result in 0.006 to 0.010 seconds without replaying execution. Cleanup interruptions retain the confirmed application exit in both the controller and worker journals. The additional cases cancel setup before VMM creation, preserve foreign same-name interfaces and tables until the fixture resolves the collision, and leave an unrelated ruleset counter unchanged.

These tests exposed three state errors before passing: a pre-spawn supervisor death could not be collected, worker recovery could overwrite a confirmed exit with an unknown result, and create retries waited until their deadline despite an authoritative unknown observation. Supervisor snapshots now persist `starting` before VMM spawn. Protocol-2 `not_started` proves no spawn, while `starting` without a child identity remains uncertain. Protocol-1 snapshots preserve their earlier conservative semantics. Worker schema 2 prevents an older executable from taking ownership of snapshots it cannot read.

The cleanup checkpoint also exposed missing interface ownership. On this host, passing `alias` to initial link creation returned success without setting the alias. The supervisor now creates both veth ends privately, sets the alias, and moves the tagged node end into the parent namespace. Tests assert that the node never exposes an untagged end at any checkpoint. The foreign-interface fixture also sets its alias explicitly. A cleanup error now leaves a bounded `network-cleanup-error.json` for diagnosis without replacing a confirmed application exit.

The upgrade suite starts a real protocol-1 supervisor using executable `d798285634e0d3444c560bced90b88ac4b5ccc825ffda48fc9215b7a3e15f4a3`, restarts the daemon with the current executable, and retains the live supervisor, VMM, network, and port publication. Later instances in that suite use protocol 2. The version suites separately prove the worker 1 to 2 migration, actual older-executable refusal of worker 2, controller 4 to 5 migration and independent downgrade refusal, and current-daemon reopening after both refusals.

All 67 workspace tests pass in `/tmp/cell-network-state-rust-4.log`. Clippy with warnings denied passes in `/tmp/cell-network-state-clippy-4.log`. `/tmp/cell-network-state-build-4.log` records the normal executable rebuild after all-feature checks.

Reproduce after building the bundle and local OCI fixture, using fresh report directories:

```sh
nix develop
cargo build -p cell-cli --locked
uv run --no-project scripts/smoke_egress.py --report-dir /tmp/cell-internet
uv run --no-project scripts/test_egress.py --report-dir /tmp/cell-egress-runtime-current
cargo build -p cell-cli --locked --features fault-injection --target-dir target/faults
uv run --no-project scripts/test_egress_faults.py --report-dir /tmp/cell-network-faults
```

Add `--older /path/to/worker-1/cell` to the runtime suite to exercise live upgrade. Run `test_publication_versions.py` with `--older-schema 4 --capability egress` for the older controller, or `--older-schema 5 --capability skip` for the independent worker migration. Each requires its corresponding real older executable.

The reports in this section left upstream TCP fallback and resolver pressure open; the following increment exercises both. These results establish diagnostic execution. Jailed qualification is deferred, and the wider local-release requirements in [the plan](../plan.md#milestone-2-docker-like-local-release) remain incomplete.

## DNS concurrency and resolver lifetime

The resolver now uses dnsmasq's foreground mode with eight TCP workers in a dedicated PID namespace. Debug mode is no longer used for new attempts. One lifetime owner and one dnsmasq parent bring the maximum process count to ten. Each process has a 128-descriptor hard limit, a 64 MiB address-space hard limit, and core files disabled. Stricter inherited limits remain effective. Cache capacity remains 256 and the outstanding UDP-forward limit remains 16. Controller, worker, guest-bundle, and guest-protocol versions are unchanged.

| Report                           | Result          | Checks |
| -------------------------------- | --------------- | -----: |
| `/tmp/cell-dns-pressure-7`       | diagnostic_pass |     11 |
| `/tmp/cell-dns-network-faults-2` | diagnostic_pass |     15 |
| `/tmp/cell-dns-internet-2`       | diagnostic_pass |      8 |
| `/tmp/cell-dns-upgrade-2`        | diagnostic_pass |     12 |

| Input                  | SHA-256                                                            |
| ---------------------- | ------------------------------------------------------------------ |
| Normal executable      | `432d5b230c15bae0f5b7765e60304fefd5769b775d23c2442c1a6fa05e42e482` |
| Fault executable       | `59df8d9cd4bb6c0f845f6a35767b753607c12e3e5b4fbad194293dc973a567de` |
| DNS acceptance driver  | `d0647b7efee5a49ef10f9c21b909db88704a4db05a330dc7f59275f2be78dafa` |
| Guest DNS probe source | `607d964128873632f2eea4d1a74a24c8e782427a21dd112bd947f8dff7404b38` |
| DNS fixture index      | `f69c67c1b277c91cd742d4c888a3fb85ecc8723790828007821b359df568f3e6` |

The DNS application fixture has manifest `sha256:fd20306be20bd25b9fcda5e55d4b3579205391c7c60da3854964e4641a183266`. Its static probe is built with the host Rust musl target and packaged into a local OCI image. Preparation follows the ordinary VM-only image pipeline. The application tests run in real Firecracker VMs against a separate, bounded upstream service in a disposable network namespace. No internet service is needed for this suite.

The upstream deliberately returns a truncated UDP response. The guest retries TCP and receives the complete 1,316-byte DNS answer; the upstream log independently records both protocols. A repeated ordinary lookup produces only one upstream query. When the guest submits 64 distinct queries and the upstream holds replies, dnsmasq forwards exactly 16 distinct names and refuses the other 48. Releasing the held batch restores resolution within 0.197 seconds, including one retry while the outstanding table drains.

The guest then opens 32 TCP connections with incomplete DNS length prefixes. Process inspection observes exactly eight workers, one parent, and one lifetime owner, with all limits read from `/proc`. The largest observed descriptor count is 17. Sixteen independent UDP lookups through sixteen exec commands complete in 1.200 seconds while those TCP clients remain connected. Management stays responsive, and a subsequent truncated-answer lookup succeeds after clients disconnect. With another 32 stalled connections, stop completes in 0.212 seconds and terminates every recorded resolver process. These are single observations under concurrent acceptance runs, not latency guarantees.

Separate cases repeat saturation before killing either the supervisor or the resolver owner. Both terminate every recorded resolver descendant. Supervisor loss leaves the original VMM live and unknown until stop; resolver loss causes its supervisor to terminate the VMM with an unknown outcome. Neither case replaces the attempt. Final collection leaves no owned node interfaces or nftables tables. The [unshare manual](https://man7.org/linux/man-pages/man1/unshare.1.html) describes the `--pid --fork --kill-child` lifetime mechanism; the [PID namespace manual](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html) describes termination of namespace members when init dies.

Earlier failed reports drove the corrections. `/tmp/cell-dns-pressure-2` reproduces blocked UDP resolution while debug-mode dnsmasq handles an incomplete TCP request. The maintained dnsmasq TCP worker mode fixes that blockage; a dedicated PID namespace makes worker termination independent of orderly parent cleanup. `/tmp/cell-dns-pressure-4` also exposes an intermittent management handshake failure. Formatting `CONNECT PORT` directly into a Unix stream can produce several writes, while [Firecracker 1.17's parser](https://github.com/firecracker-microvm/firecracker/blob/v1.17.0/src/vmm/src/devices/virtio/vsock/unix/muxer.rs) does not retain a partial command on `EAGAIN`. Cell now formats the complete line before writing it. This changes connection setup and does not replay an application action.

`/tmp/cell-dns-network-faults-1` reproduces an asynchronous veth teardown race before the link-deletion checkpoint. Its retained `network-cleanup-error.json` records that the interface disappeared between inspection and deletion. The supervisor now pins its private network namespace across `setns` and explicit node-side cleanup. The final 15-check fault report reaches every setup and cleanup checkpoint, preserves foreign resources, and releases reservations.

The final internet smoke verifies public DNS, HTTP, certificate and hostname validation, empty-trust-store rejection, daemon-restart continuity, isolated cached execution, and cleanup with the new resolver. Cold acquisition through launch takes 27.669 seconds, and the cached isolated run takes 3.913 seconds. The live-upgrade suite starts executable `5f663b468ec1fc93998200f97a49e29d588eaaf20784ec087978a98176987506`, adopts its existing supervisor and resolver unchanged, and creates subsequent instances with the updated resolver. All four reports capture the unchanged schema-6 guest bundle recorded above.

All 67 workspace tests pass in `/tmp/cell-dns-rust-3.log`; Clippy with warnings denied passes in `/tmp/cell-dns-clippy-3.log`. `/tmp/cell-dns-build-5.log` records the normal rebuild after all-feature checks. The DNS driver also passes Ruff's checks, Python syntax validation, and formatting.

Reproduce inside `nix develop` after building the current host executable and trusted guest bundle:

```sh
uv run --no-project scripts/build_oci_fixture.py --mode dns --output fixtures/oci/dns
uv run --no-project scripts/test_egress_dns.py --report-dir /tmp/cell-dns
```

The previous section's internet, runtime, and fault commands remain applicable. The per-process address-space limit is not an aggregate network RAM reservation. The next increment below adds connection and traffic budgets and shared network-memory admission.

## Traffic budgets, NAT ownership, and shared admission

New attempts now apply the compiled budget in `network/limits.json`: 1,024 active flows, 128 new flows per second with a 1,024-flow burst, and separate directional packet and byte buckets. Application and builder admission share the same reservations. Public networking adds a conservative 768 MiB per instance, including resolver address-space ceilings and a kernel-network allowance. The [networking contract](../docs/networking.md#network-budgets-and-admission) gives the complete limits and their scope.

| Report                              | Result          | Checks |
| ----------------------------------- | --------------- | -----: |
| `/tmp/cell-network-limits-5`        | diagnostic_pass |     13 |
| `/tmp/cell-network-slots-3`         | pass            |      6 |
| `/tmp/cell-budget-network-faults-3` | diagnostic_pass |     16 |
| `/tmp/cell-budget-internet-1`       | diagnostic_pass |      8 |
| `/tmp/cell-budget-dns-2`            | diagnostic_pass |     11 |
| `/tmp/cell-budget-images-1`         | diagnostic_pass |     19 |
| `/tmp/cell-budget-cli-1`            | diagnostic_pass |     17 |
| `/tmp/cell-budget-upgrade-1`        | diagnostic_pass |     12 |
| `/tmp/cell-budget-packets-1`        | diagnostic_pass |     23 |

| Input                        | SHA-256                                                            |
| ---------------------------- | ------------------------------------------------------------------ |
| Normal executable            | `e1cd57a70193a73d07ebfd60332ef691f3d3d869a029306fc89c3696ba2a3d53` |
| Fault executable             | `3b7f55f57d50beab6e5c5bb58db1d2245acdd0e40f53d2c02ea81cb969f562a8` |
| Lease fixture executable     | `c09014161c3fc1f3754ca0b27489937d04cff44e6eac65a2b8eba59d37706104` |
| Budget                       | `a26ada608d3eae1bfc5e5cc8f97b722c0dfb5020db01c0a2e7a144d0bab4d432` |
| Policy template              | `ad9a82ca01a09c439e44ec461b77a626e9fc74aa1a8954807d51ffbbea9ddf5e` |
| Guest traffic probe source   | `aa4cfb6bc334a3961ab24da196cda524decfa4cd06bab28930200727863a4b8f` |
| Traffic and admission driver | `61f3287db4304d71dcadb381d56ba3407795482864592e98ff5fb83009d03236` |
| Subnet and tracking driver   | `a6ead1674d299c7c940ec45b4c4afa490bbb8118fd36b4171aa3c1c8a366112f` |

The traffic, interruption, internet, DNS, and upgrade reports capture the unchanged schema-6 guest bundle. The image workflow records its resulting prepared artifacts; the prepared CLI and packet suites record their own fixture identities. The normal executable serves the internet, DNS, image, CLI, and upgrade suites. The fault executable serves the traffic and interruption suites. The packet proof runs the current shared policy directly. The flake now supplies conntrack-tools 1.4.9 for scoped state collection; no Rust toolchain was added to the flake.

The traffic suite runs actual microVMs against a separate TCP/UDP service in disposable namespaces. Of 1,088 simultaneous TCP connection attempts, exactly 1,024 stay open. Excess connections fail while management remains usable, and closing the connections restores capacity. The test workload raises its own guest descriptor limit to 4,096 so that it reaches the network budget. The initial run, `/tmp/cell-network-limits-1`, had instead hit the guest's default descriptor limit.

| Traffic workload                  | Accepted by the namespace policy | Dropped by the exercised limiter |
| --------------------------------- | -------------------------------: | -------------------------------: |
| 200,000 outbound small packets    |                    7,747 packets |                  192,253 packets |
| 70,000,000 outbound payload bytes |            38,333,232 link bytes |                   23,156 packets |
| 200,000 inbound small packets     |                   10,038 packets |                  189,963 packets |
| 70,000,000 inbound payload bytes  |            39,851,196 link bytes |                   22,093 packets |

Named counters verify the actual limiter, and each observation is checked against its token-bucket envelope over the measured interval. The upstream independently receives 7,747 small packets and 37,581,600 large-payload bytes from the outbound tests. Guest observations verify inbound delivery, and an ordinary TCP request succeeds after every workload. Link counters include headers, so their byte totals differ from application payloads. These are concurrent diagnostic observations, not throughput benchmarks.

A separate churn phase attempts 5,000 short TCP connections. It admits 1,553 and refuses 3,447 through the new-flow limiter in 4.157 seconds of observation. That fits the configured initial burst plus refill allowance. Node tracking grows from 1,035 to 2,554 entries, and instance tracking grows from 1,035 to 2,284, with no growth beyond admitted flows. Closed TCP entries can remain resident after the active count drops; the connection-creation rate and flow-specific retention policies constrain that churn. No global timeout setting is changed.

The admission portion bind-mounts a trusted two-field memory fixture over `/proc/meminfo` inside the disposable node's private mount namespace. It reports 2 GiB total and available memory. A 256 MiB public VM and a 128 MiB isolated VM run, while another public VM is refused before its launch intent. An uncached image conversion remains queued. The test stops the public application but pauses its still-live supervisor at the DNS-cleanup checkpoint. The worker journal retains pending cleanup and the image job remains queued. Releasing the checkpoint completes termination and permits conversion. A later public run succeeds after daemon restart. The caller's memory-total view and mount namespace remain unchanged.

Collection now removes parent-namespace tracking state for an attempt's original source address before deleting the node table. The table's immutable `lease4` set pins that subnet even when the supervisor, abstract socket, and veth are gone. Allocation reads routes and retained table reservations, then rechecks after acquiring the slot. Older tables use their protected-address metadata. Cleanup verifies the table owner and, for new tables, the declared uplink before deleting tracking entries. The [conntrack manual](https://netfilter.org/projects/conntrack-tools/conntrack-manpage.html) documents the original-source filter; the implementation treats an empty deletion as success and preserves other command errors.

The traffic suite inserts a deliberately unrelated tracking entry before creating workload traffic. After all instances stop and disappear, that entry is the only one left. The lease suite separately forces several candidates with the same initial slot. It kills one owner, observes interface and socket release, and proves that its retained table prevents reuse. Repeated collection deletes its own tracking entry while preserving another live lease's entry and the unrelated entry. The collected slot is then reused while other networks stay live. Corrupting the stored slot to point at another lease causes cleanup to refuse before deleting that lease's tracking state.

The lease suite also reproduces and fixes an allocation bug: `/tmp/cell-network-slots-2` allocates over an existing `/32` host route because `ip` reports that route as a bare address. The parser now handles both CIDRs and bare host addresses. The final suite preserves the foreign route. Sixteen interruption checks cover eight setup and four cleanup checkpoints, plus cancellation, foreign interface/table collisions, and an unrelated ruleset sentinel. The new cleanup checkpoint lies after tracking deletion and before table removal.

Reservations now follow durable termination proof rather than application state alone. A known application exit can precede VMM or resolver termination, so stopped and failed attempts keep their reservation until confirmation. Successful confirmation persists in the worker journal and is no longer reset by a later snapshot. A Rust regression exercises retention with a live process identity, then release and repeated reconciliation after termination. Application and image-builder admission both use this reservation calculation.

The final public smoke cold-runs the pinned Python image in 28.493 seconds and runs its cached isolated variant in 3.877 seconds. Public DNS, HTTP, certificate and hostname validation, empty-trust-store rejection, daemon-restart continuity, and cleanup pass. The live upgrade uses real older executable `5f663b468ec1fc93998200f97a49e29d588eaaf20784ec087978a98176987506`. Its existing supervisor remains unchanged; later instances use the new backend. New budgets and cleanup behavior are not retrofitted onto that older supervisor.

All 68 workspace tests pass in `/tmp/cell-budget-rust-6.log`; Clippy with warnings denied passes in `/tmp/cell-budget-clippy-3.log`. The normal and fault rebuilds are recorded in `/tmp/cell-budget-build-4.log` and `/tmp/cell-budget-fault-build-3.log`. Python syntax, Ruff checks for the new drivers, Rust formatting, Nix formatting, and whitespace checks pass. No phase or local release is closed by these networking results.

Reproduce inside the locked development shell, after building the trusted bundle and ordinary OCI fixture:

```sh
cargo build -p cell-cli --locked
uv run --no-project scripts/build_oci_fixture.py --mode network --output fixtures/oci/network
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_network_limits.py --report-dir /tmp/cell-limits
uv run --no-project scripts/test_egress_faults.py --report-dir /tmp/cell-network-interruptions
cargo build -p cell --example network_lease --locked
uv run --no-project scripts/test_network_slots.py --report-dir /tmp/cell-slots
```

The 768 MiB network charge is conservative and can limit instance density. It reserves resolver ceilings rather than typical resident memory. The kernel allowance is admission headroom, not a separately enforced aggregate kernel-memory ceiling in diagnostic mode. The wider local-release requirements, including interactive sessions, file copy, and named volumes, remain in [the plan](../plan.md#milestone-2-docker-like-local-release).
