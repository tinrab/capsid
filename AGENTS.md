Capsid runs ordinary Linux applications in Firecracker microVMs, in gVisor sandboxes, in Docker containers, or, for trusted images, as host processes in a user namespace, through one CLI.

This is a greenfield project with no users to keep compatible with:

- No backwards compatibility.
- No deprecated aliases, migration layers, or temporary shims.
- No legacy code paths.

When an API, a message, or a stored format changes, update every caller in the same change and delete the old form.

Functionality comes first while Capsid is young.
Don't benchmark, profile, or tune: write the simple correct version, and leave performance work out of plans and changes unless a feature can't work without it.

Code must keep the boundaries between the CLI, the host controller, workers, VM supervisors, and guests.

Explore the relevant crates before changing them, and inspect the closest existing implementation before adding an API.

Private notes for this checkout, such as the current plan and where reference material lives, are in `wip/AGENTS.md` when it exists; read it before starting larger work.

## Branches

Development happens on `develop`, the default branch: a feature branch starts from it and merges back into it.
`main` holds what is released, and `develop` merges into it only to stage a new release.

## Environment

The toolchain comes from `flake.nix`, loaded by direnv (`.envrc`: `use flake`).
Rust comes from rustup, in the version and with the targets of `rust-toolchain.toml`; the Nix shell adds Firecracker, the guest kernel and tools, the prebuilt V8 that `capsid-isolate` links (through `RUSTY_V8_ARCHIVE`), and the rest of what the fixtures and acceptance suites need.
Run Python through `uv`; the justfile does this for every script.

## Commands

| Task                                                                                                      | Command                                                                           |
| --------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| Format Rust and Python                                                                                    | `just format` (`just format-check` only checks)                                   |
| Type-check every target and feature                                                                       | `just check`                                                                      |
| Formatting, links, Ruff, no-slop, the API schema, the TypeScript workspace, then Clippy with denied lints | `just lint` (`--fix`, `--package <crate>`)                                        |
| Workspace tests, then the tests of the Python SDK and of `install.sh`                                     | `just test` (a filter runs only matching Rust tests)                              |
| Build the binaries                                                                                        | `just build`                                                                      |
| Build a release in `dist/VERSION/`                                                                        | `just release` (`--sources` adds the archive of sources)                          |
| Run the CLI from the checkout                                                                             | `just run <args>`, such as `just run doctor`                                      |
| An acceptance suite                                                                                       | `just test-cli --report-dir <dir>`                                                |
| Every acceptance suite, after building fixtures                                                           | `just test-all <report-dir>` (`--only <suite or group>`, `--jobs <n>`)            |
| Build the root-capable test VM, then drive it                                                             | `just vm-build`, `just vm up`, `just vm run <recipe>`                             |
| The command reference in `www/docs`, from the commands' help                                              | `just docs-cli`                                                                   |
| Repository syntax rules                                                                                   | `cargo xtask no-slop` (`--fix`, `--fix-dry-run`, `-p <crate>`)                    |
| The API's JSON Schema for the TypeScript SDK, and the constants both SDKs share with the model            | `cargo xtask api-schema` (`--check`), then `pnpm --filter @capsidjs/sdk generate` |

- `just --list` describes every recipe; the acceptance suites live in `scripts/test_*.py`.
- `just lint` runs `scripts/dev.py` first, which checks formatting, the local links in every Markdown file and the style of the documentation's pages (`scripts/check_docs.py`), Ruff, and shellcheck on `scripts/install.sh.in` and `scripts/try_release.sh`, then `cargo xtask no-slop`, then `cargo xtask api-schema --check`; when `pnpm` is on the path, it checks that the TypeScript SDK's generated types match the schema and runs the workspace's lint, typecheck, and format check; Clippy comes last.
- Acceptance suites start real VMs: they need KVM and the fixtures that `just fixtures` builds in `fixtures/`, which is gitignored.
  A fixture rebuilds when its inputs change, such as the guest agent; `just test-all` runs it first.
  The suites that need root run in the test VM with `just vm run test-all /results/all --root`.
- Suites that inject faults, such as `test-ha`, need a binary built with the `fault-injection` feature: `just test-all` builds one, a suite that can't do without it reports `BLOCKED`, and the others leave out their fault cases.
- Work that needs root, such as the jailer, gVisor, and Docker daemon settings, runs in the test VM described in `nix/capsid-test-vm.nix` and `scripts/vm.py`.
  It mounts the checkout read-only and writes results to `.artifacts/vm/results`; build on the host first.
- Do not run several cargo commands at once against the shared `target/` directory; concurrent builds delete each other's artifacts.
- Batch changes before compiling or testing; builds and acceptance runs are slow.

## Repository layout

Every crate is a directory in `crates/`, and the root `Cargo.toml` is the workspace's.
The host is split into crates by layer; a crate depends only on crates in its own layer or the layers before it.
The layers, from the bottom:

1. Shared definitions: `capsid-core`, `capsid-protocol`, `capsid-model`, the OCI crates, `capsid-nix`, `capsid-history`, `capsid-file`, `capsid-raft`, `capsid-p2p`, and `capsid-relay`.
2. Guest programs: `capsid-guest`, `capsid-durable-sqlite`, `capsid-agent`, `capsid-builder`, `capsid-workspace`, and `capsid-isolate`, which build for musl and run only in guests.
3. Host primitives: `capsid-host`, `capsid-identity`, `capsid-kms`, `capsid-acme`, `capsid-oidc`, `capsid-runtime`, `capsid-task`, `capsid-client`, `capsid-egress`, `capsid-issuer`, `capsid-offsite`, `capsid-screen`, and `capsid-check`.
4. Storage and errors: `capsid-database`, `capsid-placement`, `capsid-authority`, `capsid-worker-journal`, `capsid-store`, `capsid-error`, and `capsid-fault`.
5. Node runtime: `capsid-attempt`, `capsid-artifact`, `capsid-bundle`, `capsid-dataset`, `capsid-disk`, `capsid-quorum`, `capsid-durable-storage`, `capsid-segment-log`, `capsid-ledger-storage`, `capsid-network`, `capsid-publication`, `capsid-checkpoint`, `capsid-transfer`, `capsid-volume`, `capsid-supervisor`, and `capsid-preparation`.
6. Cluster: `capsid-cluster-protocol`, `capsid-membership`, `capsid-cluster-registry`, `capsid-egress-authority`, `capsid-attachment`, `capsid-proxy`, `capsid-edge`, and `capsid-announce`.
7. The worker: `capsid-worker`.
8. Controllers: `capsid-controller`, then the domains that take its `Context` (`capsid-recovery`, `capsid-job`, `capsid-relocation`, `capsid-workload`, `capsid-workspace-host`), then `capsid-guest-gateway`, `capsid-cluster`, and `capsid-api`.
9. Binaries: `capsid-daemon` wires the host service together, `capsid-sim` runs a cluster in one process, and `capsid` is the executable.

When a change would need an edge to a higher layer, move the item down or pass it in as a value or a trait.
Items that cross a crate boundary are `pub`; the rest stay private or `pub(crate)`.
Shared test fixtures sit behind a `testing` feature on the crate that owns them.

### Shared definitions

- `capsid-core`: what every crate shares, the guest programs included: the `named_enum!`, `uuid_id!`, `string_newtype!`, `sql_text!`, `checked_conversions!`, `failure_constructors!`, and `wrapped_errors!` macros, `Category` and the `Failure` error with its chain walk, locks that survive poisoning, polling, throttles, request rates, random numbers that follow from a seed, `Places`, which one holder may take only so many of, the longest silence of a connection, atomic files, `/proc` readers, length-prefixed frames, range checks, `Scratch` directories, diagnostics, error reports, and unit constants.
  It depends only on std, serde, uuid, base64, rustix, and zeroize, with rusqlite behind its `sql` feature and schemars behind its `schema` feature.
- `capsid-protocol`: versioned, size-bounded messages between the host and the guest, with the IDs they carry, vsock ports, the frame codec, and SHA-256 content digests.
  Its `fs` module has the operations of `capsid fs` on one file at a time, which travel as a copy action, with their limits and replies.
- `capsid-model`: the instance specs, lifecycle types, API request and reply types, API route table, time types, and IDs that the CLI, the host, and manifests share, with their validation; it re-exports the IDs from `capsid-protocol`.
  Its `dev` module has `capsid.toml` and `capsid.lock`, and `image` the images: `version` has names with their versions, `request` pulls, imports, and commits, `build` the builds of Dockerfiles, and `steps` the steps that `capsid image build-steps` and `capsid dev build` commit, with their keys.
  Its `cluster_file` module has the file that `capsid cluster up` takes.
  Its `egress` module has what a launch may reach: none, a closed network, the public internet, or a policy, or in `allowed` the hosts and the secrets at hosts that it names itself, with the rules for host names in `host`, how a request carries a secret in `form`, and what a sandbox reached and was refused in `status`.
  Its `change` module has what `capsid set` changes of a sandbox that was started already.
  Its `ledger` module has the calls to a ledger: in `call` those to one shard, in `many` those to several at once, in `shard` the shards and their snapshots, in `assignment` the list of the shards that each replica should have, and in `reader` the services that read a ledger by name.
  Its `private_network::address` module derives the address of each name in a private network from the number of its service.
  Its `release` module has `release.json`, which names a release's files by digest and the formats it reads and writes.
- `capsid-nix`: what Capsid reads of Nix without Nix, written from the specifications in Nix's manual: nix32, store paths, signed `.narinfo` files, and a streaming reader of Nix archives that writes tar entries.
- `capsid-history`: what the clients of a database asked and what it answered, as JSON lines with the names of Jepsen, and in `check` whether some order of the operations explains every answer.
  `register` checks keys that hold one value without a search, since each value is written once, `growth` lists and sets, and `search` keys that were deleted, up to a limit.
- `capsid-image`, `capsid-registry`, `capsid-oci-spec`: OCI image selection and validation, in `capsid-image`'s `check` the one read of a new layer that checks its digests and counts its files, in `commit` a layer added to an image, applying layers to a root directory, registry pulls and pushes, the OCI data models, and in `capsid-image`'s `artifact` the shapes of the bundle and script artifacts that `capsid-registry` pushes and pulls.
  `capsid-oci-spec` derives in part from oci-spec-rs; `crates/capsid-oci-spec/tools/generate_models.py` regenerates its image models from the pinned sources in `crates/capsid-oci-spec/tests/spec/`.
- `capsid-file`: file snapshots and publication for `capsid cp`, in `operations` the `capsid fs` operations confined to a sandbox's root, and in `archive` the canonical tar whose digest is a bundle's ID.
- `capsid-raft`: the replicated command log behind several controllers.
- `capsid-p2p`: peer networking between hosts over libp2p.
- `capsid-relay`: the thread-based relay and connection pool that carry forwarded TCP streams over guest channels in the guest agent.
  Its `stream` module has the streams between host and guest that outlive the connection carrying them, which a capture cuts: `open` on the side that starts one, and `Streams` on the side that takes them; `link` has the protocol without sockets, and `pump` the thread that moves the bytes.

### Guest programs

- `capsid-guest`: what the guest programs share: boot configuration, the host channel and its accept loop, and the guest error type.
  In a VM the guest listens on vsock; in the other runtimes it dials the host and keeps a waiting connection for each port, which the switchboard in `capsid-runtime` hands out.
- `capsid-durable-sqlite`: the SQLite database of one durable, which the script host and the guest agent of a durable sandbox share: it turns the pages each transaction changed into a commit for the replicas, and keeps user SQL off its hidden `_capsid_` tables.
- `capsid-agent`: the guest init and supervisor, PID 1 in every guest; it runs a launch's init steps, then its sidecars, then the application, and on stop the pre-stop hook before the signal.
  It writes and renews the workload identity files and the certificates of project authorities that a launch asks for.
  In a durable sandbox with storage it answers `/v1/storage/sql`, `/v1/storage/kv`, and `/v1/alarm` itself from the key's database, and delivers the key's alarm through its worker.
  Its attachments stay open through the capture of a VM and close in a restored one.
  Every command is a session in `sessions`, which any number of clients read and signal by its ID while one is attached, and which it ends itself at the command's timeout.
  In a VM, programs run in a mount namespace of their own, which `namespace` makes.
  For a sandbox that runs containers of its own, `containers` mounts the control groups and the directory for their files.
  Before a capture that stops a VM, it writes changed files to the disk and drops the page cache.
  In a restored VM, `renewal` wipes the pages that programs marked with `MADV_WIPEONFORK` and ends their connections before they run.
  Its `trust` module makes programs trust the egress gateways' authority: in the image's bundles, in the places its own tools read, in variables, in a store for Java, and in Chromium's policies, with a record of what it changed, so that a commit leaves it out.
  In a VM it opens each volume's drive through dm-crypt, with the four device-mapper ioctls in `crypt`, formats a drive it finds blank, grows a filesystem that is smaller than its drive, freezes one for a backup, says how full it is, and in `volumes::faults` fills or fails one, or holds back what no program synced.
  It tells the supervisor whether the guest is busy, a command running, a program that holds it awake, or a TCP connection from outside that the agent carries, for a sandbox that may sleep.
  Its copy service runs `capsid fs` operations as the copy owner, with no copy slot or receipt, since each operation is safe to repeat.
- `capsid-builder`: the guest program that makes an ext4 disk from the layers of an image; the host never runs filesystem tools on image content.
- `capsid-workspace`: the guest service behind shared workspaces.
- `capsid-isolate`: the script host, which runs a project's JavaScript scripts in V8 isolates through the `v8` crate, with the runtime layer in `js/`: the Web APIs in `web.js`, the streams of the WHATWG standard in `streams.js`, the bindings of `env` in `bindings.js`, the instances of durables in `durables.js`, and the events of an invocation in `runtime.js`; bodies pass through it in pieces, over the channel in `body`; it reads scripts through the guest API, and reaches what a version binds in `env` there too, naming the script in `x-capsid-script`: buckets, KMS keys, certificate authorities, functions, its sandboxes, the project API as `env.CAPSID`, and the events its `event` handler takes.
  It is not a default member, since it links V8.

### Host primitives

- `capsid-host`: durable files, versioned records, file locks, the state layout (`StateRoot` and its directory types), process identity, liveness, and boot time, with `ProcessOnBoot` for a process that a record names, owner binding and bounded child waits, the runtime mode (`Jailed` for a root daemon in the host's own user namespace, `Confined` otherwise), joining another process's namespaces, transient units of the system's or the user's systemd manager (`systemd::Units`), with the unit whose stop empties the host before it goes down, deadlines, service tasks, output capture, and in `net` the frame codec, stream relays, accept loops that outlive a failed accept, permit admission, HTTP bodies, client connections, and header parsing, and in `net::hop` the hop-by-hop header rules with the forwarding of a request that may switch protocols.
  Its `secret` module has the sealing keys and their contexts, secret values, key shares, the sealed stream of controller snapshots (64 KiB records, each bound to its place), the sealed files of checkpoints and setup snapshots, whose 64 KiB pieces are compressed and sit in fixed slots after a table with the length and digest of each, so `SealedFile` opens one piece without the rest and a later file of the same sandbox shares the pieces that didn't change, `LedgerCipher`, which seals a ledger's entries and snapshots on a worker's disk, and `KeyDirectory`, the host's directory of keys in `/dev/shm`.
  Its `userfault` module has the userfaultfd calls of the page server, each `unsafe` with its invariant, and whether a VMM can make one; its `verified` module records in an extended attribute that a file matched its digest, so an unchanged artifact isn't hashed again.
  Its `Error` carries a `Category`, which `capsid-error` keeps when it converts or classifies one.
- `capsid-identity`: cluster identity: the certificate authority that signs member certificates, the TLS client and server configurations built on them, certificate inspection, and the identity and membership records with the private credential files they live in.
  A controller keeps only its own certificates and their key, in `cluster/credentials.json`; the authority's key is in the registry.
  Its `voucher` module has the statements that a controller signs for one member to show another, each for a purpose of its own, and `proof` the signatures under them and under requests to renew a certificate that has ended.
  Its `workload` module signs and verifies the ES256 tokens and issues the X.509 certificates of workload identity, from keys the controller store keeps sealed.
  Its `gateway_ca` module makes the cluster's authority under which egress gateways stand for hosts with a secret, and its leaves for a day.
  Its `project_ca` module makes the roots of projects' certificate authorities, with name constraints for their domains, and their leaves, from DNS names or a CSR.
  Its `ssh` module writes OpenSSH user and host certificates signed by an Ed25519 key, for projects' SSH authorities.
  Its `acme` module makes the keys, CSRs, and TLS-ALPN-01 challenge certificates of edge certificates, and reads an issued chain's dates and renewal ID.
  No other crate depends on `rcgen` or `x509-parser`; its `Error` carries a `Category`, which `capsid-error` keeps when it converts one.
- `capsid-kms`: the operations of a project's KMS keys on `aws-lc-rs`: key generation for each type, AES-256-GCM with the project, key, version, and the caller's context as associated data, signatures and HMACs, data keys, and the `capsid:v<N>:` text of ciphertexts and signatures.
  The leader runs it; no key leaves the controller store.
- `capsid-acme`: the ACME client the leader orders edge certificates with, over `instant-acme` and the workspace's `reqwest`: account registration, orders through TLS-ALPN-01, renewal information, and `Challenges`, the digests of the challenges waiting for an edge to answer.
- `capsid-oidc`: the relying party the leader signs people in with: an OpenID Connect provider's discovery document and keys, the device authorization grant, the authorization code grant with PKCE for a sign-in in a browser, and RS256 and ES256 ID tokens checked on `aws-lc-rs`, with the claims that name a person and their groups.
  It fetches the metadata documents of OAuth clients whose IDs are URLs, only from public addresses.
- `capsid-runtime`: the instance runtimes: Firecracker commands, through the jailer or, on a confined host, the `confine` task in `firecracker::confine`, which shuts the VMM in its VM directory with no capabilities, in `firecracker::lent` the host memory that a capture mounts in the namespace of a running VMM, configuration with the balloon that gives freed guest memory back, and snapshots, in `GuestAssets` the check that a worker boots only its own kernel and runtime disk, in `gvisor` the bundle, the launcher, which also saves the sandbox and freezes its disks while they are copied, and the digest of gVisor's programs, the Docker `Engine` and its probes, the host runtime's unpacking, namespaces, and mounts in `host`, the guest `Channel`, in `channel::switchboard` the thread of a supervisor that listens for a guest without vsock and gives callers the connections it made, the `Drivers` a host discovers, with the systemd manager its attempts run under, and the boot `Artifact` records with their integrity checks.
  Its `Error` carries a `Category` and the Docker client's errors, classified by HTTP status.
- `capsid-task`: the command line of the internal helper tasks, `Task`, `AttemptTask` for the tasks that take only an attempt, and `Invocation`, with which the binary re-executes itself as a supervisor, the check of an image, the maker of its disk, a network helper, or the `join` task that a user unit starts in the worker's namespaces, and `spawn_helper`, which launches one.
- `capsid-client`: the HTTP client for the daemon API over its Unix socket or SSH, with the `Stream` and `Attachment` types it returns.
  Its `call` module says how long the daemon may take to answer each route.
  The CLI completes operations the daemon delegates to a peer worker through the `Delegate` trait, which `capsid_attachment::direct::delegated::Delegator` implements.
- `capsid-egress`: guest egress: in `access` the policies with their rules for secrets, their limits, and the customer's own proxy that one names in `via`, in `dns` the DNS server of a guest, in `names` the address in `198.18.0.0/16` that stands for each allowed name, in `gateway` what carries the connections to these addresses, and ends TLS to add a secret at the hosts that have one, in `lease` its questions to the leader, and in `resolver` the lookup that pins and checks real addresses.
  The gateway reaches the leader through the `Authority` trait, which the network helper in `capsid-daemon` implements: it asks each second for the policy and its secrets, and takes portions of the limits.
- `capsid-issuer`: database credentials that a controller creates for one attempt and revokes when it ends, with the PostgreSQL issuer.
- `capsid-offsite`: backups of the cluster in an S3 bucket: the client in `bucket`, over `rusty-s3` and the workspace's `reqwest`, the names and keys of pieces in `key`, the files of a backup in `index`, and in `repository` what is sent, published, checked, and deleted.
  Its `cut` and `courier` modules are for a worker, which reads a file in pieces and carries each with a pass that the leader made: a signed URL and the key of that piece alone.
- `capsid-screen`: the screens of sandboxes, which are VNC servers on their port 5900: a VNC client for pictures, clicks, and keys, which takes only the raw encoding and checks every size a guest sends, the page that shows a screen, and the bridge between the page's WebSocket and the port, which for someone who may only watch follows both directions in `viewing`: their input ends the connection, and what is copied on the screen doesn't reach them.
  The page inlines noVNC, which the pnpm package in `viewer/` bundles into `src/viewer.html`; `just lint` checks that the two match.
- `capsid-check`: the driver of `capsid check run` and `capsid check sim`, which tests a database that runs on Capsid: `clients` that use it at every replica through the HTTP requests in `contract`, `keys` the keys that they use, `follower` the service that shows what the database has later, such as a search index, `steps` of faults from a seed or a file, which `nemesis` makes through the project's API, and the `report` with its verdict, over the history that `capsid-history` checks.

### Storage and errors

- `capsid-database`: what the SQLite databases share: `StoreError`, opening a database and checking its schema version, the `records` helpers that run named statements, record encoding, `Target` lookups, and transaction helpers.
- `capsid-placement`: node capacity reports, the memory and disk reservations that placement and worker admission share, the choice of a worker for an instance under its placement rules, the instances a preemption would stop, in `relief` the sandboxes that sleep so that others get memory, and the worker to keep free for what waited long.
- `capsid-authority`: the controller's SQLite authority replicated over `capsid-raft`, with the controller and registry schemas, leadership, joins, snapshots, commit notifications, and, in the leader's memory, the load that publishers, proxies, and workers report, with when each sandbox that may sleep was last busy and when each worker last had the current table.
  Its `succession` module makes the authority of a new era from a snapshot or from the database of a controller that survived, and `fence` keeps the controllers of an earlier era out.
- `capsid-worker-journal`: a worker's journal: its membership, the attempts it runs and their history, and the deliveries it received from controllers.
  Its `testing` feature exposes a journal of an enrolled worker.
- `capsid-store`: `ControllerStore`, the controller's records over the authority, with request receipts, the queue of what waits for room, and the recovery database.
  Its `images` module keeps images, the names with their versions, and the steps of builds, with what a project pays for their blobs, `images::removal` what goes and what is refused while something uses it, and `image_builds` the builds of Dockerfiles.
  Its `named` module looks records up by ID or name for every record that `named!` declares, and its `controller::bindings` module finds the instances, runs, workloads, pools, functions, and scripts that bind a bucket, a secret, or another record, so that nothing in use is removed.
  Its `edge` module keeps routes and API keys and compiles the edges' table; `edge::passes` keeps the tickets and passes of people who open a route, `edge::links` the links to a sandbox's screen or DevTools, with who made each and which were ended, `edge::file_links` the links that carry one file, which are sealed and not stored, and `edge::addresses` the addresses that edges share, with their BGP passwords sealed under the keyring's root.
  Its `buckets` module keeps the objects of buckets as rows, with their conditions and the blobs they name, in `listing` the keys under a prefix, in `usage` what each bucket holds and pays for, counted as objects change, in `deletions` those that wait until a ledger is trimmed, and in `holders` the three workers that hold each blob, which it picks, repairs, has checked, and forgets.
  Its `egress::allowed` module makes the policies of launches and changes that name hosts and secrets themselves, and `egress::leases` answers the gateways: the newest policy and secrets, portions of the limits, and certificates.
  Its `gateway_ca` module keeps the authority of the egress gateways, with its key sealed under the keyring's root.
  Its `instances::change` module changes sandboxes that were started already; each change raises a number, and the worker reports the one that the sandbox runs with.
  Its `children` module keeps the sandboxes that a sandbox or a script started, by `Parent`.
  Its `forks` module keeps the forks of running sandboxes, each with the capture that it removes at the end.
  Its `faults` module keeps the faults a project injects: it marks an instance's for its worker, gives workers the partitions and delays of private calls and the faults of ledger replicas in their routes, moves a ledger for `ledger-move`, and ends each at its time.
  Its `sleep` module puts a sandbox idle for its `sleep_after_ms` to sleep in an in-place checkpoint, wakes it with one restore however many calls ask, and ends the sleep once the restore settles; `sleep::standby` keeps the copies of it on a second worker.
  Its `pressure` module finds the sandboxes that make room on workers that promised their memory more than once.
  Its `saves` module takes the saves of sandboxes with `standby = "always"`, names the attempts whose leases a heartbeat renews, and in `takeover` hands a sandbox whose worker is gone to the one that has its save.
  Its `leaving` module follows a worker whose host goes down: which of its sandboxes fall asleep, and what wakes or starts again once it is back.
  Its `hold` module says whether a restored state waits to be accepted, until when nothing that it doesn't name is deleted.
  Its `offsite` module keeps the bucket of the cluster's backups, with its access key and the key of the backups sealed under the keyring's root, and says when one is due; `ledgers::restoring` and `durables::shards::restoring` give what lost its last worker to others, which fill it from a backup.
  Its `volumes::growth` module gives volumes a larger size, which the next start applies, and `volumes::usage` keeps in the leader's memory how full they are.
  Its `relocations` module hands an instance to another worker under its own ID, with the copies of its volumes from `volumes::spares`, and `dispatch::departures` keeps what the worker it left still has to remove.
  Its `ledgers` module keeps the shards of ledgers in `shards`, with what workers follow of them, in `lineage` how shards follow one another and when one goes, in `assignment` which replica of a service should have each shard, in `readers` how far each named reader is, which trims wait for, and in `forks` the forks of ledgers.
  Its `ledgers::keys` keeps each ledger's data key, sealed by its project's key, from which the leader derives a key for each shard, and gives that one only to the workers that keep the shard's replicas.
  Its `dispatch::adoption` module takes in the inventories of workers after a restore or a rebuild: it adopts what the leader and the worker both know, and stops or gives up the rest.
  Its `checkpoints::keys` keeps each checkpoint's data key, sealed by its project's key, which the leader gives only to the worker that captures or restores the checkpoint; `volumes::keys` keeps the keys of Firecracker volumes the same way, named by the volumes, backups, and checkpoints that hold their ciphertext, and gives one only to the worker that holds the volume for an instance there that mounts it.
  Its `authorities` module keeps projects' certificate authorities, with the newest root's key sealed by the project's key, and issues their certificates.
  Its `kms` module keeps the versions of KMS keys, each sealed by its project's key, rotates them on their period, and runs each operation for the API and the guest gateway.
  Its `certificates` module keeps the ACME account and the certificates of route hosts, with their keys sealed under the keyring's root, and plans what to order, renew, or check.
  Its `ssh_gateway` module keeps the SSH gateway's host key and the key that certifies people's sessions, each sealed under the keyring's root, and finds the SSH authority whose key signed a certificate.
  Its `oidc` module keeps the OIDC providers people sign in through, with their client secrets sealed under the keyring's root, and `sessions` the sessions of people who signed in, by the SHA-256 of their bearers.
  Its `oauth` module keeps the sign-ins in browsers until their clients redeem their codes, the clients that registered, and the refresh tokens of OAuth grants, which rotate and end their session when an old one comes back.
  Its `testing` feature exposes the store fixtures that the higher crates' tests use.
- `capsid-error`: the host's `Error` and `Result`, their categories, and the conversions from every lower crate's error.
- `capsid-fault`: the fault points that acceptance suites trigger; they compile to nothing unless the `fault-injection` feature is on.

### Node runtime

- `capsid-attempt`: the records of one instance attempt that the worker and the VM supervisor share: `SupervisorConfig` and `Snapshot`, each with its checked `load`, `ProcessState` with recorded child processes, stop intents, network options, private network context, the attempt's logs, and `local_channel`, which opens a checked guest channel.
  Its `keys` module has the keys of checkpoints and volumes that the worker gets from the leader through the `Keys` trait, implemented in `capsid-cluster`, and hands to the supervisor in the `KeyDirectory`.
  Its `lease` module has the file in which a worker tells its supervisors how long the attempts with a standby may run on.
- `capsid-artifact`: the blobs of images on a controller in `image_blobs`, the cache of a worker in `image_cache`, which has blobs, disks, directories, and guest assets, and what it removes to make room, in `pieces` the files of one directory that arrive in pieces and are named by digest, in `versions` the manifests that name such files, which datasets and backups of volumes are, in `unheld` the files that no controller has, and in `blob` the blobs of buckets on a worker: uploads under an ID, joins of parts, checks of their digests, and the sweep.
- `capsid-bundle`: code bundles, stored as canonical tars and staged into guests before launch.
- `capsid-dataset`: versioned datasets: files by digest for each project, resumable copies between hosts, the directories that sandboxes mount, in `erofs` the read-only disk of a version that Firecracker attaches, what a worker removes to make room, and the new versions that sandboxes wrote.
  A Firecracker guest's agent mounts each version's drive, an overlay over it for a writable (`:rw`) mount, and sends a new version's tree back after a clean exit; under gVisor the agent mounts the overlays over versions that runsc binds at hidden paths.
- `capsid-disk`: instance and volume disks: claims, leases, backing files, and the ext4 formatter.
- `capsid-quorum`: what durables and ledgers share to keep data on several workers: the fence of generations, the majorities a claim needs, the `Peers` trait through which requests reach the other replicas, with their timeouts, the table of the replicas' stores a worker has open, `offload` for work on files, and reports that are sent again until the leader took them.
- `capsid-durable-storage`: the storage of durables on a worker, built on `capsid-quorum`: the database files of each shard's objects under `durables/<class>/<shard>/`, which it writes without SQLite, the replica protocol with its commit and claim rounds and a deterministic simulation of them, the worker's shard routes, seats, and lease, the requests, serial turns, and alarms of its durable sandboxes, and the meters it reports to the leader.
- `capsid-segment-log`: a log kept on up to three workers, built on `capsid-quorum`: a replica's append-only chunk files and snapshots, encrypted with the log's cipher, the sequencer that numbers entries and acknowledges them at a majority, generations and log generations, the claim round that adopts the log a new sequencer serves, replicas that lost data, trims, and a simulation with mutations that checks no acknowledged entry is lost.
- `capsid-ledger-storage`: ledgers on a worker, built on `capsid-segment-log`: the replicas under `ledgers/<id>/`, opened with each shard's key from the leader through the `LedgerAuthority` trait, which `capsid-cluster` implements, and in `sequencing` the sequencers a worker runs from its routes, with claims and epochs, the window that answers retries by request ID, limits on size and rate, and snapshots, the report to the leader, and a simulation of writers that race and retry, with mutations.
  Its `followed` module keeps the lists of shards that a worker needs, also in files for a start without a leader.
  Its `ledgers::client` module carries a sandbox's calls to the workers that sequence the shards, in the messages of `protocol`, and `ledgers::answers` answers them.
- `capsid-network`: per-attempt network namespaces, their uplinks (a veth to the node on a jailed host, and on a confined one a user namespace of the attempt's own with `pasta` started outside it), nftables egress and protection rules, and the one helper process inside them.
  Its `rules/` holds the nftables rules and limits it embeds, and a README that describes them; the blocked destination set they share is in `crates/capsid-attempt/rules/`.
- `capsid-publication`: published ports: the host listeners and the TCP forwarders into guests.
- `capsid-checkpoint`: capturing and restoring sandboxes, the ledger of checkpoint storage on a host, and moving checkpoints between hosts.
  `capture` and `restore` have what every runtime shares: the reservation, the disks, the keys, the seal, and the manifest.
  `firecracker` and `gvisor` write and load the memory; `barrier` stops the guest's programs and binds a restored guest to its attempt, and `layout` says where the runtime of an attempt finds its files.
  In `opened` it keeps one plaintext copy of a checkpoint on a host that its forks and later restores hard-link, counted by its links and swept when idle, which for a capture exists before the sealed files do; in `firecracker::pages` the page server, a thread of the supervisor that fills a restore's memory from the sealed file through Firecracker's `Uffd` backend, the pieces the guest touches first, and zeros where the balloon took back a page it had placed; and in `transfer::lazy` the copy from a checkpoint's holder that a restore starts from before the memory has arrived.
  Its `gate` module pauses and resumes the VM for captures, restores, and the lease, in a thread of its own for the lease.
  Its `baseline` module remembers the checkpoint that a sandbox was last captured into or restored from, which the next one shares unchanged pieces with, `firecracker::changes` marks the memory file for a snapshot of only the pages that the guest wrote, for sandboxes with `track_changes`, and `firecracker::reclaim` has the balloon take the guest's free memory before a capture that stops it.
  The supervisor seals a capture and opens a restore with the checkpoint's key, which the worker hands over through `capsid_attempt::keys`; its `keys` module keeps the host key that seals snapshots after a setup.
- `capsid-transfer`: resumable extent transfers of artifact files between hosts, with their staging, the `Manifest` trait and generic folder fetch, upload, and receive, digest checks, the pieces that a copy takes from an earlier one on the host, and the sweep of fetched copies; checkpoints and volumes build on it.
- `capsid-volume`: named volumes: provisioning, which leaves a Firecracker volume for its guest to format inside the encryption, in `backup` the backups, which are pieces of 4 MiB that a project's backups share, with the freeze of a volume in use, in `growth` the longer file of a volume that grows, moves between hosts, and the volume controller.
- `capsid-supervisor`: the VM supervisor process that boots one attempt, monitors it, and in `snapshot` captures and restores snapshots of booted guests and of functions after their setup.
  Its `monitor` module also makes the faults of one instance that a project injects, itself or through the guest's agent.
- `capsid-preparation`: the guest asset bundle, in `requests` the pulls, imports, and commits that the leader runs, a few at a time and with turns for projects, with the check of new layers in a helper process, and in `disk` the builder VM with which a worker makes an image's disk.

### Cluster

- `capsid-cluster-protocol`: the wire protocol between nodes: the route table, the request client and its TLS connections, enrollment, grant, renewal, recovery, peer binding, and session messages, relay plans with their limits, and in `worker_protocol` the ALPN names of what workers serve to other nodes.
- `capsid-membership`: a member's side of the cluster: enrollment, certificate renewal and recovery, peer bindings, and the libp2p runtime with its authority checks.
- `capsid-cluster-registry`: the controller's record of members: enrollment tokens, certificates, peer bindings, worker sessions, relays, and the placement helpers that read them.
  Its `ca` module keeps the key of the cluster's certificate authority, sealed under the keyring's root once there is one, and `marks` the labels and taints of nodes.
- `capsid-egress-authority`: the egress authority service a worker runs: the local socket through which its egress gateways ask for their leases, portions, and certificates, which it forwards to the controller.
  The controller's half is in `capsid-cluster`.
- `capsid-attachment`: the attachment broker: tickets that connect a client to a process, port, or workspace on any worker, worker selection for them, direct connections to workers under a controller's voucher, with the `Delegator`, and targets that name a worker alone, such as the operator's calls to a ledger's sequencer and the leader's work on backups of the cluster.
- `capsid-proxy`: service proxies: the routes a controller assigns to proxies, the proxy and relay runtimes, in `ingress` the connections of proxies and publishers to replicas on other workers, and backend connections to a guest port.
- `capsid-edge`: the HTTP edge: routes by host and path to whatever has replicas, a service or one sandbox, in `screens` the pages of sandboxes with a screen and the DevTools of browsers, with what a link opens in `links`, API keys, the passes that browsers of people carry in `people`, TLS certificates from a directory and from the leader with the TLS-ALPN-01 answer, requests that wait for a replica, limits that hold across edges, calls of functions over HTTP, requests to the owners of durable shards, and in `shared` the connections at shared addresses.
- `capsid-announce`: the addresses that several edges share, on the edge's host: the `edge-address` helper that the worker tells each second what to announce and that undoes all of it when it ends, the configurations of BIRD for BGP and of keepalived for a floating address with what they report, the nftables table that lets only the edge's port in and passes packets of unknown connections to another edge, and the checks of `--edge-shared`.
  The leader's half, which tells each edge what to do and which one leaves first in a drain, is in `capsid-cluster`'s `edge::addresses`.

### The worker

- `capsid-worker`: admission against the host's capacity, in `images` what the worker needs of images before an instance starts, and what it no longer needs, in `grants` the memory that sandboxes get beyond their reserve, launch through VM supervisors, reconciliation, the instance feed, file management, and in `sleeping_ports` the published ports of sandboxes that sleep, also of those that moved here asleep, whose connections it holds until they wake.

### Controllers

- `capsid-controller`: the control actor's request framework: `Core`, the `Context` it lends to requests with the instance helpers the domains share, `Channel`, `ExecutionHandle`, and the waiters for pool claims, with no domain logic.
- `capsid-recovery`: state directory checks after a restart and the inventory a lost worker left behind.
- `capsid-job`: jobs, job groups, `capsid run` requests, and in `builds` the builds of Dockerfiles: their sandboxes, caches, and logins, and the import of what they made.
- `capsid-relocation`: checkpoint capture, in `fork` the steps of a fork of a running sandbox and in `removal` those of a forced removal, automatic restarts, the steps of sandbox moves, in `wake` the wakes of sleeping sandboxes, on another worker if their own can't run them, in `standby` the choice of the worker that keeps a sleeper's standby, in `saves` the sweep that saves running sandboxes and takes them over, and in `pressure` the sleeps and moves that make room on a worker short of memory, with the wakes that follow; its `volumes` module fills the volumes of workers that were given up from their newest backups.
- `capsid-workload`: workloads, sandbox pools, and deployed functions: revisions, rolling updates, autoscaling, the sandboxes that take calls, service publication, and in `wake` the sleeping sandboxes that callers wait for.
- `capsid-workspace-host`: the host side of shared workspaces: storage, mounts, data streams, and their gateway.
- `capsid-guest-gateway`: the host side of calls a guest makes: child sandboxes, function calls, brokered attachments, script hosts' storage and calls to durables, calls to ledgers, uses of KMS keys, certificates of project authorities, buckets in `gateway::buckets` and their S3 form in `gateway::s3`, with the `Holders` trait in `blobs` through which writes and reads reach the workers that hold a blob under the leader's voucher, and the gateway each worker runs.
  A script host's call acts for the script it names, checked against that script's active version, and `api` forwards the requests of a script or of a workload's sandbox to the project API.
  Its `durables` module has the `Owners` trait that reaches a shard's owner, which `capsid-cluster` implements.
  It asks the leader through the `Leader` trait in `leader`, which `capsid-cluster` implements over the member's connection, and in one process for the simulator.
  Its `faults` module has the faults of calls that a worker carries, which cut, hold, or lose the answers of calls to the guest API and to private services.
  Its `gateway::many_shards` module answers requests for several shards of a ledger at once, `gateway::grants` remembers for a moment what the leader allowed a program that reads a file of a bucket in many ranges, and `labels` has the labels of the worker that programs may see.
- `capsid-cluster`: the controller's server for members, dispatch of worker calls, deliveries, controller connections, in `controllers::succession` the restore of a snapshot and the rebuild from one controller, in `controllers::snapshot` the snapshot that the leader writes, in `controllers::artifacts` the files that a controller fetches from the others or from the bucket of a restore, in `controllers::replacement` the exchange of a stopped controller's files that a crash can't leave half done, in `controllers::revocation` the end of what a controller serves to revoked members, private services, in `published_ports` the hosts a worker lets into each published port, in `vouchers` the check of a controller's voucher, in `peer_connections` the one transport for requests between workers, in `blobs` the steps of bucket blobs that controllers and workers send to the workers that hold them, in this process or another, with the copies the leader asks for, the checks, and the sweep, in `project_api` the `ProjectApi` trait through which the leader serves the requests of scripts and sandboxes to the project API, in `durables` the requests to durable shard owners from edges and other workers, in `replicas` the requests between the workers that keep a shard's replicas, in `ledgers` the segment log's requests between a ledger's replicas and calls from other workers to its sequencer, in `checkpoint_reads` the reads of a checkpoint from the worker that holds it by the workers that restore it, the agent each enrolled worker runs, with `agent::leaving`, which empties a host that goes down, and in `log_export` what sends logs on to a project's OTLP sink.
  Its `offsite` module makes the backups of the cluster in `job`, with `ledgers`, `shards`, and `blobs` for what only workers have, and brings lost ones back in `refill`.
  The leader opens a channel to a worker through the attachment broker and asks over it, in the protocol of `wire`, for pieces to send or fetch; `worker` answers.
  `catalog` lists the ledgers and shards of a backup, which the controllers' snapshot can't restore alone.
  Its `transport::in_process` module joins a worker that shares the leader's process, with the same sessions, commands, and reports as one that connects.
- `capsid-api`: the HTTP API on the Unix socket and the TLS network listener, with API tokens, roles, and authorization, and the same router for the requests that scripts and sandboxes forward, which act as the script or the sandbox's workload with the roles granted to it.
  Its `file_links` module makes the links that carry one file of a sandbox and serves them without another credential, acting as who made them.
  Its `ssh` module is the SSH gateway a controller serves at `--ssh-listen`: certificates from projects' SSH authorities sign in as the `ssh/AUTHORITY/PRINCIPAL` subject, with the cluster's host key from the controller store, and the login names the sandbox; shells and commands run as exec sessions, the `sftp` subsystem as `capsid fs` operations, and `direct-tcpip` as TCP attachments to any port on the sandbox's loopback but the guest API's.
  Its `sign_in` module runs a person's sign-in on the leader as one streamed request: the device code, then the session once the provider vouches for a person who holds a role.
  Its `oauth` module makes the leader an OAuth 2.1 server at the route to the API: a person signs in at a provider in a browser and allows a client, such as an MCP client, the CLI's `login --url`, or an edge for a route for people, which gets a session bound to the API's origin.
  Its `mcp` module serves the `capsid` binary's MCP tools over streamable HTTP at `/v1/mcp`, each request through a client that acts with the caller's bearer over a loopback connection to the network router.
  A session's bearer acts as the person with the groups they signed in with, through the API and, with a certificate of the session, the SSH gateway.
  Its handlers return `capsid_error::Error`, whose `IntoResponse` lives in `capsid-error`.

### Binaries

- `capsid-daemon`: the host service's wiring: the control actor's periodic work, with the leader's ACME orders in `certificates`, the daemon, the internal task dispatcher, in `network_helper` the process beside each sandbox with a network, which answers its DNS and carries its private services and what its egress policy allows, and `capsid doctor`.
- `capsid-sim`: `capsid sim`: the daemon's own controller, and beside it workers whose sandboxes are sockets that answer the guest API, or processes of this machine.
  A worker has its journal, its ledgers and the blobs of buckets on disk, and its guest gateway; `links` calls the other workers' ledgers directly, `sandbox` has the sockets of an attempt, and `lifecycle` answers the events and holds that a guest agent would.
  With a program, `process` starts one for each replica, `program` has the processes that give it namespaces, the guest API at its usual address, and the names of its network, and `network` carries its connections over the leader's own routes, with their faults.
- `capsid`: the executable: the CLI and the entry points of the daemon, the VM supervisor, and the internal helper tasks.
  `capsid install`, in `install/`, sets up the host it runs on from a release: the packages, the release under `/opt/capsid`, the seal file, the systemd unit of a controller or a worker, and `/etc/capsid/host.json`, which says what it did; `capsid uninstall` undoes it.
  `capsid cluster up` and `cluster down`, in `cluster_up/`, bring the hosts of a cluster file to what it says over the operator's `ssh`: `probe` asks every host what it has, `plan` turns the file and the answers into actions, and each host's own `capsid install --request` does its work.
  What a host answers is untrusted, and never becomes part of a command.
  `capsid build`, in `build/`, uploads what `.dockerignore` leaves of the context as a version of a dataset, asks the leader for the build, and follows its sandbox; `capsid deploy` does the same for a manifest with `build`.
  `capsid cluster backup`, in `cluster_backup.rs`, sets the bucket of the cluster's backups, and `capsid cluster snapshot`, in `snapshot.rs`, restores from it on a host without a daemon.
  The wrapper around BuildKit in the build image is in `scripts/build_builder.py`.
  `capsid check`, in `check/`, tests a database as a service or in the simulator with `capsid-check`, and checks the histories of other clients.
  `runtime.rs` picks gVisor for a new sandbox when no worker has KVM, `egress.rs` has the options for what a sandbox may reach, and `sleep.rs` when one that somebody drives call by call sleeps.
  `capsid checkpoint fork --gradually`, in `gradual.rs`, asks for each fork alone and repeats those that found no room, which keeps their place in the queue; the SDKs do the same.
  `capsid dev`, in `dev/`, runs a repository's code from its `capsid.toml`: `lock` evaluates the packages in a sandbox of Nix and walks their closure over the binary caches, `build` stores the archives in the `nix-store` dataset and asks the controller (`POST /v1/nix-layers`, in `capsid-api`) for the layer before running the steps, runs mount a snapshot of the tree from the `dev-src-NAME` dataset, and an instance is a child project with the file's services and a box that each push brings up to date.
  `tree/` uploads a directory of this machine as a version of a dataset, and `batch/` runs a command on such a snapshot, once or in a job group with one job for each batch of files or lines, and downloads what the jobs wrote.
  `capsid dev run` is both with the environment's image, and `capsid blender run`, in `blender/run.rs`, with a public image of Blender that it names by digest.
  `capsid blender start` and `exec`, in `blender/`, keep a Blender open in a sandbox of the same image: a bundle brings the files in `blender/guest/`, `server.py`, which Blender runs and which keeps the scene, its variables, and a copy for after a crash, `client.py`, which `exec` starts with Blender's own Python, and `start`, which keeps Blender running.
  `capsid browser`, in `browser/`, starts sandboxes of an image whose files are in `browser/image/`: Chromium on a screen, `driver.mjs`, which runs Playwright code on one lasting connection to it, `client.mjs`, which `exec` runs as root to pass on code, to type secrets into pages of their host, and to ask a person on the screen, `relay.mjs`, which gives the DevTools protocol one address for links, and `start`, which keeps them all running and records the screen.
  The TypeScript SDK makes the same launch itself, so the two change together.
  `capsid mcp`, in `mcp/`, serves sandboxes, browsers, Blender, screens, files, checkpoints, and images as MCP tools over standard input and output with `rmcp`, through the same client and helpers as the commands, with a module of tools for each and their inputs in `mcp/input.rs`; a failed tool answers with the failure body, and `exit.rs` gives each failure category its exit code.
  No call takes longer than 45 seconds, since clients give up after 60: a tool that starts something waits for a while and then answers with a handle, which `mcp/handle.rs` defines and `wait` and `cancel`, in `mcp/wait.rs`, take; the handle holds all there is to know, and nothing is stored for it.
  Whole files don't pass through the model: `fs_download` and `fs_upload` answer with a command for the agent's own shell, `capsid cp` or `curl` with a link.
  `mcp/settings.rs` has what the person who connects an agent decides for it, the network and the secrets of sandboxes and the prefix of the images it makes, from the options or from the query of the server's URL; no tool takes these from the model.
  `mcp/remote.rs` hands the same tools to the daemon, which serves them over HTTP with the client of each request.

### Other directories

- `guest/`: guest-side scripts and probes that the fixtures install.
- `examples/`: manifests and images for services, jobs, the ledger examples, the databases on ledgers, with a booking service in Go among them, the crawler swarm, an agent beside its browser, a chat model, a batch of embeddings, Blender scripts, and a provider with customers.
- `scripts/`: fixture builders, the suite runner, and the acceptance suites with their shared modules.
  `planted_bugs.py` makes versions of the databases in `examples/databases` with one mistake each, which `test_check.py` wants `capsid check` to find.
  `release.py` packs a release, and fills in `install.sh.in`, the script that people install it with; `try_release.sh` installs, uses, and removes one on a machine that is thrown away.
- `nix/`: the test VM, the kernel's configuration, and in `third-party.nix` the programs in a release that others wrote, with the libraries linked into them, from which their licenses and sources are collected.
- `about.toml` and `about.hbs`: the licenses that crates in a release may have, and the page that `cargo about` writes of them.
- `sdk/python`: the Python SDK, the `capsidpy` package, for programs in a sandbox and on a host, with the start of `capsid sim` in `capsidpy.testing`.
  Both SDKs have `Ledger`, `Replica`, which keeps a state for each shard that Capsid gives a replica, and `Reader`, which reads all shards of a ledger by name.
- `sdk/typescript`: the TypeScript packages published under `@capsidjs`: `sdk`, the client of the HTTP API with `@capsidjs/sdk/guest` for programs in a sandbox and `@capsidjs/sdk/protocol` for fakes that answer it, whose types `scripts/generate.ts` writes from `schema/api.json`; `testing`, a fake daemon on a Unix socket and the start of `capsid sim`, for the tests of programs that use the SDK; and `script`, the types of a script's handlers, `env`, and `ctx`.
  They are ESM with no runtime dependencies, built with `tsc`; `just test-typescript-sdk` runs them against a daemon; their compiler, lint, and format settings are in `sdk/typescript` itself.
- The root is a pnpm and Turborepo workspace of `www/docs`, the packages in `sdk/typescript`, `crates/capsid-screen/viewer`, `examples/databases`, and `examples/scripts/typed`; run `pnpm install`, `pnpm build`, `pnpm lint`, and `pnpm typecheck` from the root.
  Node and pnpm come from the host, as does the Go with which `test_check.py` builds the booking service.
  `www/docs` is the documentation site, built with Fumadocs on TanStack Start; its pages are MDX files in `www/docs/content/docs`, and `pnpm lint` (Oxlint), `pnpm format` (Oxfmt), and `pnpm typecheck` check it.
  It has tabs for getting started and concepts, guides, reference, and architecture; `www/docs/README.md` says what belongs in each and how to write it.
  `pnpm deploy:production` deploys it with Alchemy to a Cloudflare Worker at `capsid.rabzelj.com`, as `www/docs/README.md` describes.
- `xtask`: the `no-slop` checker, and `api-schema`, which writes the JSON Schema of the API types that `capsid-model` and `capsid-protocol` derive behind their `schema` feature, and the constants that both SDKs share with them; it is a workspace member but not a default member, so plain cargo commands skip it.
- Dependency versions are declared only in the root `[workspace.dependencies]`, and members use `x.workspace = true`; lints also live at the root.
  `xtask` declares the dependencies only it uses itself.

## Tests

- Tests that `cargo test` runs by default must not need KVM, root, or a network.
  A test that does is marked `#[ignore = "requires …"]` and names what it requires.
- Anything that starts a VM, a container, or a daemon is an acceptance test in `scripts/`, run through a `just test-*` recipe.
  `just test` also runs `scripts/test_sdk.py` and `scripts/test_install_script.py`, which need neither.
- Fewer tests are better.
  Write one when its failure would mean lost data, a hole between tenants, guests, and host, two owners of one thing, or a main feature that doesn't work, and when no other test would fail for the same mistake.
  Don't test single fields, limits, formats, messages, derives, libraries, or that something removed is still gone.
- Every acceptance suite runs with only `--report-dir`; the other options default to the debug binary and the fixtures in `fixtures/`.
  Suites write reports and the state of failed runs outside the repository, and exit 77 when a host prerequisite is missing, which the runner reports as `BLOCKED`.
  Shared helpers live in modules such as `acceptance_arguments.py`, `cli_session.py`, `cluster_fixture.py`, and `host_prerequisites.py`; a suite never imports another suite.
- A test that needs root runs in the test VM, never on the development machine.

## Releasing

Publish only when the user asks for it, and never change what is published: a broken release gets a new version.
A release has three parts: the SDKs, the files that servers install, and the crates.
The user may want only some of them, but they share one version and the tag `vVERSION`.

### Version and tag

1. On `develop`, replace the old version in the root `Cargo.toml` and in every crate's, in `sdk/python/pyproject.toml`, and in each `package.json` of `sdk/typescript`, then run `cargo update --workspace` for `Cargo.lock`.
   `git grep -F OLD_VERSION` then finds nothing.
2. Write the notes of the release in `wip/release-VERSION.md`, with what changed and the install line for this version.
   Only GitHub keeps them.
3. Commit it as `Release VERSION`, merge `develop` into `main` with `git merge --no-ff`, and push both.
4. Tag the merge with `git tag -m "Capsid VERSION" vVERSION main`, and push the tag, which starts the workflow for the SDKs.

### The SDKs

`.github/workflows/release.yml` builds, installs, and imports `capsidpy` and the packages of `@capsidjs`, then waits for an approval to publish them on PyPI and npm.

1. Follow the run until its build job has passed.
   If the build fails, nothing is published: delete the tag, merge a fix, and tag again.
2. Give the user the link to the run, which they approve themselves within seven days, while GitHub keeps the files.
   The repository's environment `release` names who may approve, and the workflow refuses to run without a required reviewer there.
   Both registries trust `release.yml` in that environment, so there are no tokens; if publishing fails halfway, run the failed job again.
3. Install the new version from both registries in an empty directory.
   npm can take a few minutes to list it after the run has passed.

### The files that servers install

No workflow builds these.

1. With the tagged commit checked out and nothing uncommitted, run `nix develop --command just release --sources`, which writes `dist/VERSION/`.
   Files in `dist/` that are older than the tag have other code, so build them again.
2. Run `scripts/try_release.sh` on them in two fresh Ubuntu VMs, one with KVM and one with only gVisor, and never on the development machine.
   `scripts/ubuntu_hosts.py` boots such VMs.
3. Upload them as a draft, which only maintainers see, and compare the digests from `gh release view vVERSION --json assets` with `SHA256SUMS`:

    ```sh
    gh release create vVERSION dist/VERSION/* --draft --verify-tag \
      --title "Capsid VERSION" --notes-file wip/release-VERSION.md
    ```

4. Once the user agrees to publish the draft, run `gh release edit vVERSION --draft=false --latest`.
   Never mark it as a pre-release, alpha or not: `https://capsid.rabzelj.com/install.sh` leads to GitHub's latest release, and a pre-release can't be that.
5. Check the public link with `curl -fsSL https://capsid.rabzelj.com/install.sh | cmp - dist/VERSION/install.sh`.

### The crates

`just publish` lists the crates whose version crates.io doesn't have, `just publish --dry-run` builds them as crates.io would, and `just publish --publish` publishes them with the login of `cargo login`.

### The documentation

Its pages describe the newest release.
If they changed, deploy them with `pnpm deploy:production` after the release is public.
Cloudflare can serve the old pages for a few minutes.

### What a release may contain

A program that joins the guest images needs an entry in `nix/third-party.nix`, with every library that is linked into it, and a crate with another license needs a decision about `about.toml`.
An action in a workflow is named by its commit, with its version in a comment.

## The no-slop checker

`cargo xtask no-slop` must report nothing.
It reads written Rust syntax without building the crates.
Its rules live in `crates/xtask/src/no_slop/rules/`, one module per rule, registered in `rules/mod.rs`; levels and exclusions are in `[workspace.metadata.no-slop]` in the root `Cargo.toml`.
`crates/xtask/src/no_slop/UPSTREAM.md` records where the copy came from, which rules are off and why, and where it differs from upstream.

The rules include:

- test functions start with `test_`;
- fallible constructors are named `create`, not `new`;
- error messages start lowercase, unless they open with an acronym such as `HTTP`, and do not end in punctuation;
- imports are grouped into standard, external, and local roots;
- sibling declarations are separated by blank lines, and so is a multi-line block from the next statement;
- a module with child modules lives in `name/mod.rs`, never a sibling `name.rs`;
- visibility is private, `pub(crate)`, or `pub`, never `pub(super)` or `pub(in …)`;
- error contracts name a type instead of `String` or `Box<dyn Error>`, which only `main` and trait implementations may return, and errors are not mapped to their display string;
- lint suppressions name specific lints instead of `warnings` or `clippy::all`;
- modules and types are named for a responsibility, never `utils`, `helpers`, `Manager`, or `Data`;
- modules load from their conventional files, never through `#[path]`;
- paths never climb with `super::super::`; name the item from `crate::`;
- `io::Error::other` and `io::Error::new` never take a written message (a literal or `format!`) outside tests and examples; return the crate's typed error, wrapped in `io::Error::new` where a trait requires `io::Result`;
- literal durations such as `Duration::from_secs(5)` are named constants, not written in function bodies, outside tests;
- function bodies name items through imports rather than `crate::a::b` paths (`no-inline-crate-paths`);
- a failed integer conversion returns the out-of-range error, never `try_from(..).unwrap_or(X::MAX)` (`no-saturating-try-from`);
- `lock`, `IgnoreNotFound`, `is_default` (also for zero), the test `Result` alias, and the `KIB`, `MIB`, and `GIB` constants come from `capsid-core`, never a copy (`no-shared-helper-copies`);
- Tokio runtimes are built in `main` or through `capsid-daemon`'s `runtime::block_on`, outside tests and examples (`no-runtime-builder`);
- unit conversions scale by named constants such as `SECOND_MS` and `MIB`, never a written `1000` or `1024` or a power of either (`no-unit-literal-math`);
- a `Duration` constant's name ends in its kind: `_TIMEOUT`, `_INTERVAL`, `_DELAY`, `_GRACE`, `_TTL`, or `_MARGIN` (`no-unnamed-duration-kind`);
- `map_err(|_| ..)` keeps the original error as a source or says why it carries nothing (`no-discarded-error`), and an error is attached with `with_source`, never printed into another error's message; elsewhere it becomes text through `report()` (`no-printed-error`);
- types that derive `Deserialize` refuse unknown fields, except documents of other parties, whose exception says whose they are (`require-deny-unknown-fields`);
- an enum of unit variants that is serialized is a `named_enum!` (`require-named-enum`);
- SQL statements are named constants, except `PRAGMA` and transactions (`no-inline-sql`);
- `try_exists()?` instead of `exists()` (`no-unchecked-exists`);
- an inline test module over 120 lines moves to `name/tests.rs` (`no-long-inline-tests`);
- a blank line separates the fields of a struct (`require-field-spacing`, with a fix).

Exceptions take the form `// no-slop-allow: <rule> -- <reason>` on the line before the target.

## This repo is public

Everything pushed stays public in history.
Before committing, check the staged diff:

```sh
git diff --cached | rg -n '/home/|/tmp/|/run/user/|/nix/store/|\.ts\.net|GPU-[0-9a-f]{8}|sk-ant-|ghp_|ses_[A-Za-z0-9]{20}'
```

Keep these out of commits:

- secrets, tokens, registry passwords, and the contents of credential and key files;
- anything from the development machine's filesystem: real paths, mount points, user and group names, machine names, and hostnames.
  Write repo-relative paths, and use made-up names, such as `operator@server.example`, in docs, tests, and fixtures;
- addresses of real servers, SSH targets, and the output of `capsid doctor`, `nvidia-smi`, or `ip` that carries device UUIDs, PCI bus IDs, MAC addresses, or host addresses;
- session IDs, chat or issue-tracker links, and quotes from private sessions, chats, or calls;
- people's names attached to their plans, opinions, or private discussions, and private repos or branches;
- agent handoff notes, plans, research notes, raw evidence, logs, acceptance reports, and other temporary files.
  Keep them in `wip/`, which is gitignored, as are `.artifacts/` and `fixtures/`;
- copies of third-party source kept for reference; they belong in `wip/` too, and code that ports from one says where it came from by project and path.

## Constraints

- **Style guide:** [assets/RUST_STYLE_GUIDE.md](assets/RUST_STYLE_GUIDE.md) is the source of truth for Rust engineering and style; read the relevant section before changing a crate.
- **Documentation:** [assets/DOCS_STYLE_GUIDE.md](assets/DOCS_STYLE_GUIDE.md) is the source of truth for the pages in `www/docs`; read it before writing one.
  A change to a command, a field, a limit, or what a part does updates the page that owns the fact in the same change, and the guide says which page that is.
  The pages in `www/docs/content/docs/reference/cli` are generated: change the help text in `capsid`, then run `just docs-cli`.
- **No documentation comments:** don't write `///` or `//!` comments.
  The code changes too often for written API documentation to stay true, and names and types carry the contract.
  When you change an item that has a documentation comment, delete the comment instead of updating it.
- **Inline comments:** write an inline `//` comment only where the code cannot say something itself, such as a workaround, a non-obvious invariant, or an ordering that would otherwise look wrong, and say why.
  Don't write comments that restate the next statement.
- **Unsafe code:** the workspace denies `unsafe_code`; system calls go through `rustix` and `nix`.
  The few exceptions, such as the `pre_exec` hooks in `capsid-agent`, allow it on one function and explain the invariant in a `// SAFETY:` comment.
- **One sentence per line:** write new Markdown prose with each sentence on its own line.
- **Formats:** a change to a stored or wire format bumps its constant: in `crates/capsid-model/src/versions.rs`, or the crate's own `VERSION`, such as the guest protocol's; a new constant also goes into `Formats` in `crates/capsid-model/src/release` and into `capsid version`.
  `capsid version --json` and a release's `release.json` list them as `formats`, and `capsid cluster up` refuses to upgrade a cluster in place across a release whose formats differ, since nothing migrates old state.
- **Lock files:** `Cargo.lock` is checked in, and the justfile builds with `--locked`; let cargo manage it.
- **Work files:** temporary work files, notes, and todo lists go in `wip/`.
