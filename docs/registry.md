# Registry image support

`cell run IMAGE` uses a cached image or acquires a missing anonymous registry image on the selected daemon. `cell pull IMAGE` prepares an image ahead of time or refreshes a mutable tag. Neither command requires a Docker daemon.

The host acquires OCI metadata and opaque layer blobs. The builder VM validates and unpacks the image. Application guests receive no network device or registry credentials.

## References and selection

Short names use Docker Hub. `alpine` normalizes to `docker.io/library/alpine:latest`, and `team/app:v2` normalizes to `docker.io/team/app:v2`. Explicit registries and ports remain part of the reference. Docker Hub's API uses `registry-1.docker.io`. The aliases `index.docker.io` and `registry-1.docker.io` normalize to `docker.io`.

Tags preserve case. Repository names follow the distribution reference parser. IPv6 literal registry references are unsupported by this parser. SHA-256 is the supported digest algorithm. A digest takes precedence over an accompanying tag. References contain no URL scheme, user information, query, fragment, or whitespace. Both input and normalized references are limited to 512 bytes so persisted references remain readable.

OCI indexes and Docker manifest lists select exactly one Linux `amd64` image. Unsupported platforms are skipped without downloading their layer content. An absent CPU variant or `v1` is supported. Other variants and mandatory OS features are skipped in both descriptors and configurations. No supported match, ambiguous matches, nested indexes deeper than four, and descriptor budgets above 128 fail resolution. The root digest identifies the tag response or requested digest. The selected manifest digest identifies the application image within an index.

OCI manifests and Docker schema-2 manifests support tar and gzip layers as described in [image inputs](images.md#inputs-and-selection). Zstd, foreign layers, external descriptor URLs, and artifact manifests are unsupported.

## Commands and API

| Command                                    | Behavior                                                                                                       |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------- |
| `cell pull IMAGE`                          | Resolves, downloads, prepares, and prints the normalized reference.                                            |
| `cell pull IMAGE --request-id UUID --json` | Starts or observes the same durable pull and prints its operation after success.                               |
| `cell image ls --json`                     | Includes prepared registry references and their immutable digest aliases.                                      |
| `cell image inspect IMAGE`                 | Inspects a prepared reference, including its selected manifest and preparation result.                         |
| `cell run IMAGE`                           | Uses a cached image, or acquires and prepares a missing registry reference before creating the instance.       |
| `cell run --pull never IMAGE`              | Starts no registry acquisition. Cached images run offline, and already accepted local preparations can finish. |
| `cell inspect --request UUID`              | Reads a waiting or terminal run request, or its original committed creation.                                   |
| `cell cancel UUID`                         | Prevents a waiting run request from creating an instance.                                                      |
| `cell image prune --all`                   | Collects unused registry images and source content while retaining active operations and instances.            |

The CLI sends progress and retry identities to stderr. JSON and application output use stdout. A disconnected CLI does not cancel an accepted pull. The CLI waits up to 420 seconds. A timeout leaves the durable job available through the same request ID.

`POST /v1/image-pulls` accepts `request_id` and `reference`. `GET /v1/image-pulls/UUID` reads its operation. States are `queued`, `resolving`, `transferring`, `preparing`, `ready`, and `failed`. The operation contains the normalized request, pinned root and selected manifest digests, source content identities, and preparation ID. It contains no caller filesystem path or authentication state.

A successful pull publishes its normalized reference and immutable root and selected-manifest references. Exact local import names take precedence during `run` and inspection. Otherwise the daemon normalizes a registry reference before lookup. Existing instances retain their original selection.

## Retry and refresh behavior

The daemon records the input before network access. It commits a verified acquisition plan and selected digests before downloading layers. A retry with the same request ID returns the original operation. A changed reference returns HTTP 409. Normalized equivalent references compare equal.

After a daemon crash, acquisition resumes with the persisted plan and digest-addressed blobs. It verifies the plan and existing content before reuse. A missing or corrupt committed plan fails the request. The daemon never resolves its mutable tag again to repair a missing plan.

A fresh pull request resolves the tag again. The last accepted pull owns publication of that mutable name. An older pull can finish and retain its own result, but cannot overwrite the newer name after a restart. A failed refresh preserves any previously published image name.

Preparation uses the existing durable builder jobs. Builder failure remains distinct from acquisition failure. An uncertain builder attempt retains its resources and is not replayed. Retrying a failed pull preserves that failure. A new request can try again.

`ready` records retain historical success after explicit eviction. The preparation's `availability` reports `evicted`. Retrying an evicted pull reports the eviction and requires a new request ID to prepare again.

## Automatic acquisition during run

The default pull policy is `missing`. An exact local image name takes precedence, followed by a normalized registry reference. A ready image launches without registry access. A missing image starts a durable child pull. A local import that is still preparing can finish without starting registry acquisition.

Before acquisition begins, the controller stores the original launch input, reserves the instance name, and allocates the child pull identity. A request cannot change its image, name, launch options, resources, or pull policy after acceptance. Repeated input returns the same request. Different requests cannot claim its reserved name, including through the fully resolved instance API.

Once resolution is committed, the parent follows that child's pinned selection. It never consults the mutable image alias again. A ready child remains a cache root until the parent commits its instance, even if another pull replaces the alias or cache collection restarts. The parent completion, instance, original creation operation, and resolved configuration commit in one controller transaction.

`POST /v1/runs` accepts `request_id` and `run`. `run.pull_policy` accepts `missing` or `never` and defaults to `missing` when absent. Cached launches return the existing creation shape with `instance` and `operation`. A waiting launch returns `request_id`, the original `run`, an immutable `source`, and `state`. `GET /v1/runs/UUID` returns that request until creation commits, then returns the original creation. Pre-instance states are `pending`, `failed`, and `cancelled`. Pending stages are `queued`, `resolving`, `transferring`, and `preparing`.

The CLI waits through acquisition and preparation, reports progress on stderr, then uses the existing instance lifecycle and exit status. `--detach` still waits for application launch before printing the instance name. A disconnected client does not cancel an accepted request. Retry with the same `--request-id` to observe its result. `cell inspect --request UUID` also works while waiting, after failure or cancellation, and after the created instance has been removed.

At most 128 run requests can wait before instance creation. A full queue returns HTTP 503 without binding the rejected request ID. Waiting requests appear through request inspection rather than `ps`, because they do not yet have an application instance or VM attempt. Cancellation and failure before instance creation release the name and queue slot. Their request IDs retain terminal history and cannot launch later.

`cell cancel UUID` calls `POST /v1/runs/UUID/cancel`. Repeated cancellation is idempotent. Cancellation prevents application creation. The independently owned pull or builder can still finish and populate the cache. If an instance has already been committed, cancellation returns a conflict with its UUID. Use `cell stop` and `cell rm` for that instance.

`--pull never` fails clearly when the requested image is absent and initiates no registry operation. It can wait for a selected local import already in progress. The policy is part of creation input, so changing it on a previously accepted request returns HTTP 409. An explicit `cell pull` remains the way to refresh an already cached tag.

## Transport policy and limits

TLS verification is enabled by default. The daemon supports anonymous Bearer token challenges and requests pull scope for the actual repository. Tokens remain in one in-memory session. Cross-origin redirects receive no registry Authorization header. Authentication bodies, response bodies from failed requests, and signed redirect URLs do not appear in diagnostics.

Ambient proxy variables, Docker login files, and credential helpers do not configure this client. Private registry login and persistent credentials are unfinished.

Trusted daemon configuration can add PEM trust roots with repeatable `--registry-ca PATH`. Each file is limited to 64 KiB, with at most 16 files. Repeatable `--registry-http-loopback HOST:PORT` permits plaintext only for exact literal loopback authorities. HTTP is never enabled implicitly. HTTPS redirects cannot downgrade to HTTP, including an explicitly permitted loopback endpoint. These options must be supplied again when restarting the daemon.

| Limit                                                 | Value                                              |
| ----------------------------------------------------- | -------------------------------------------------- |
| Active node acquisitions                              | 2                                                  |
| Pending pull operations                               | 128                                                |
| Session deadline                                      | 180 seconds                                        |
| One request including its body                        | 60 seconds                                         |
| Connect and TLS establishment                         | 5 seconds                                          |
| Idle response reads                                   | 10 seconds                                         |
| Redirects per request                                 | 5                                                  |
| Retries for transport failures, HTTP 429, or HTTP 5xx | 2                                                  |
| Accepted `Retry-After` delay                          | At most 2 seconds                                  |
| One manifest or configuration                         | 1 MiB                                              |
| Combined resolution metadata                          | 8 MiB and 256 objects                              |
| Token response and token value                        | 64 KiB and 16 KiB                                  |
| Selected layers                                       | 128                                                |
| Unique selected source content                        | 512 MiB                                            |
| Internal serialized acquisition plan                  | 40 MiB                                             |
| Generated OCI transport archive                       | 512 MiB including headers                          |
| Reserved temporary disk                               | 2 GiB per acquisition, plus 512 MiB node headroom  |
| Reserved host memory                                  | 256 MiB per acquisition, plus shared node headroom |

Response limits apply to streamed bodies, including responses without Content-Length. Partial downloads cannot publish a CAS object. Completed blobs require exact size and SHA-256 matches.

Acquisitions share memory and future disk reservations with applications,
builders, management VMs, volume provisioning, and artifact uploads. Declared
service publishers also count toward memory admission. A pull stays `queued`
before network access until a slot and both budgets fit. Unreadable ownership
prevents new acquisition. A queued pull with an existing selection retains it.

The complete acquisition budget remains reserved until its worker thread has
ended and the controller has joined it. An acquired archive retains its GC pin
through that join and persistence of its pull record. That durable record then
protects the archive until preparation accepts it. Existing files also reduce
filesystem free space, so this accounting is conservative while acquisition
is active. The temporary budget covers source blobs, the acquisition plan,
the generated archive, and its publication copy.

Graceful controller shutdown cancels asynchronous acquisition and joins every
worker before releasing the node state lock. Blocking filesystem operations
can delay that shutdown; their reservations remain held until they finish.
The 180-second session deadline bounds registry work after admission, rather
than queue waiting or every blocking host filesystem operation. When upgrading
from an older controller that detached its acquisition threads, wait for the
old process to exit before starting its replacement.

The node reserves cache capacity before publication. Independent acquisition leases cover up to 385 source and plan objects. Source blobs, the plan, and the generated transport archive count against the cache quota. Pending pulls remain pruning roots across daemon loss. Completed source content can be collected once preparation owns its result. See [cache accounting](images.md#cache-limits-and-collection).

The internal archive adapts registry content to the existing builder input. It packages opaque blobs and metadata without extracting layers. The cache can temporarily contain both source blobs and the archive, and charges both. Staging and private builder disks have separate bounds. Streaming CAS content directly into a builder input would remove this duplicate transport storage.

## Dependencies and compatibility versions

The host transport uses Reqwest `0.13.5` with rustls, `oci-spec` `0.10.0` for distribution references and OCI data types, and `http-auth` `0.1.10` for authentication challenge parsing. `Cargo.lock` pins transitive dependencies. Guests do not include the HTTP client.

The acquisition adapter controls streaming limits, redirects, scope, and deadlines. This avoids an OCI client API that buffers metadata or token responses before the caller can impose those bounds. Relevant implementations are [Reqwest](https://github.com/seanmonstar/reqwest), [oci-spec](https://github.com/containers/oci-spec-rs), and [rust-oci-client](https://github.com/oras-project/rust-oci-client). Layer extraction remains delegated to umoci inside the builder.

Docker schema-2 manifests require a private OCI metadata adaptation for umoci. The builder first verifies the original manifest, configuration, layer digests, and DiffIDs. It then changes media-type labels in a private manifest used for unpacking. Original source bytes and the selected manifest digest remain unchanged in durable results. The current materialization recipe is `cell-builder-0.1.0/umoci-0.6.0/ext4-5`.

Trusted guest bundles use the [current bundle schema](versions.md) and declare that recipe and TCP forwarding and egress capabilities 1. New bundles also declare volume-mount and readiness capabilities 1. The builder control protocol remains version 2, as do the application guest protocol and prepared metadata. Rebuild older bundles with `scripts/build_builder.py`. Image catalog schema 2 protects registry roots. The controller schema protects run requests, name reservations, publication declarations, immutable egress policy, attempt history, and volume pins. The worker journal protects supervisor ownership and volume-aware disk handling. Older daemons reject upgraded state before serving or collecting cache data. See [networking](networking.md) and [named volumes](volumes.md).

## Verification commands

[Registry admission qualification](../verification/registry-admission.md) records
the shared resource, actual worker termination, archive pin, cancellation,
and restart checks with their exact artifacts and reproduction commands.

The deterministic reader tests exercise HTTP, TLS, token scope, redirects, limits, integrity, and saved resolutions without KVM:

```sh
cargo build -p cell-registry --example fetch --locked
uv run --no-project scripts/test_registry_fetch.py --report-dir /tmp/cell-registry-reader-evidence
```

The public CLI tests use a local registry fixture and real microVMs:

```sh
cargo build -p cell-cli --locked
uv run --no-project scripts/test_pulls.py --diagnostic-unjailed --report-dir /tmp/cell-pull-evidence
cargo build -p cell-cli --features fault-injection --target-dir target/faults --locked
uv run --no-project scripts/test_pulls.py --cell target/faults/debug/cell --faults --diagnostic-unjailed --report-dir /tmp/cell-pull-fault-evidence
```

Automatic creation, offline policy, cancellation, source binding, and ready-child collection races have their own workflow:

```sh
uv run --no-project scripts/test_auto_runs.py --diagnostic-unjailed --report-dir /tmp/cell-auto-run-evidence
uv run --no-project scripts/test_auto_runs.py --cell target/faults/debug/cell --faults --diagnostic-unjailed --report-dir /tmp/cell-auto-run-fault-evidence
```

A separate public-registry smoke test requires an image pinned by digest:

```sh
uv run --no-project scripts/smoke_pull.py --reference docker.io/library/alpine@sha256:DIGEST --diagnostic-unjailed --report-dir /tmp/cell-public-pull-evidence
```

Use `scripts/smoke_run.py` with the same arguments to test a cold `run` followed by `--pull never`, without an explicit pull or import. Use a digest from the [recorded evidence](../verification/phase-2.md). Public registry availability is not required by deterministic regression tests. Diagnostic results establish functional behavior with KVM, while privileged containment qualification remains deferred.

Current controller and worker schema versions are listed in [protocol versions](versions.md).

### Platform selection across upgrades

New pulls persist the `linux_amd64_v1` selection policy with their verified
metadata. Records without a policy retain the previous decoder and selection
rules, so replay cannot silently retarget a committed pull. Unknown policies
are rejected. Controller schema 23 and pull catalog schema 2 prevent older
executables from opening records produced under the new policy. Worker schema
9, image catalog schema 2, and guest protocols are unchanged.
See [platform and upgrade verification](../verification/platform-selection.md).
