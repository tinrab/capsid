# Image support

Cell imports local OCI image layouts and runs their application filesystems in Firecracker VMs. The image commands use the daemon selected by `--socket`. `cell pull` prepares public registry images. `cell run` acquires missing registry images automatically unless `--pull never` requires local content. See [registry support](registry.md).

## Inputs and selection

`cell image import SOURCE --name NAME` accepts an OCI layout directory or an uncompressed tar archive of that layout. Layout version `1.0.0` is required. Docker-save archives, compressed outer archives, and transport links or special files are unsupported.

The client packages directory inputs as regular `oci-layout`, `index.json`, and `blobs/sha256/DIGEST` files. It opens nested directories through directory descriptors and rejects symlinks. Source paths stay on the client. The daemon receives an opaque archive and its SHA-256 identity.

The supported platform is Linux `amd64`, mapped to the backend's `x86_64` kernel and runtime. An absent CPU variant or `v1` is supported. Images requiring another variant or mandatory OS features are skipped during index selection. Both descriptor and configuration requirements must match. Platform selection happens inside the builder before unpacking. An index must select exactly one matching image. `--reference NAME` selects a top-level descriptor's `org.opencontainers.image.ref.name` annotation. Nested indexes have a depth limit of four and a total descriptor budget of 128.

The parser recognizes OCI image indexes, manifests, configurations, and tar or gzip layers. Docker schema-2 manifests, configurations, and gzip layers also pass the registry fixture workflow. The builder adapts private media-type metadata for umoci after validating original content and retains the original source digest. This does not establish compatibility with every Docker image. SHA-256 is the only supported digest algorithm. Zstd layers and foreign layers are unsupported.

The builder checks descriptor sizes and digests, uncompressed layer DiffIDs, and resource limits before `umoci` applies layers. The host never extracts layer filesystems or mounts a guest-modified filesystem. Import does not execute the image entrypoint.

## Verified compatibility

Pinned Linux amd64 fixtures passed real-KVM application runs:

| Base                               | Application used for verification                                        | Identity      |
| ---------------------------------- | ------------------------------------------------------------------------ | ------------- |
| Alpine                             | Image-provided musl-linked BusyBox and shell                             | UID/GID 0     |
| Debian trixie slim                 | Repository-owned dynamically linked C probe using the image's glibc 2.41 | UID/GID 0     |
| Distroless base Debian 13, nonroot | Same C probe using the image's glibc 2.41, without a shell               | UID/GID 65532 |

Debian and distroless fixtures append a probe layer and process configuration to the pinned bases. Their derived manifests differ from the upstream manifests; receipts retain both identities. The probe uses the standard ELF loader path and `libc.so.6`, without a Nix library search path. The host verifies and copies opaque blobs; only the builder unpacks application layers.

Each fixture passes a finite command, two simultaneous long-running applications, noninteractive exec, daemon restart with unchanged VM identities, signal handling, instance removal, and immutable cache reuse. Filesystem fixtures cover whiteouts, opaque directories, ownership, permissions, symbolic links, and hard links. The glibc fixtures also preserve a PAX `user.cell` extended attribute and a zero modification timestamp through conversion and application mount.

These results qualify the pinned images and exercised behavior. Additional
[filesystem metadata checks](../verification/filesystem-metadata.md) cover binary
and text `user.*` attributes, POSIX access and default ACLs, Linux file
capabilities, setuid and setgid execution, a FIFO, and a character device with
major 1 and minor 5. The [current metadata profile](../verification/metadata-policy.md)
also verifies block-device metadata and the supported timestamp boundaries.
The checks exercise permissions as non-root users inside
application VMs. They also verify nanosecond modification times before 1970 and
after 2038, and hard-link sharing after an overlay write and retained restart.

Preparation recipe `cell-builder-0.1.0/umoci-0.6.0/ext4-8` requires a rebuilt
builder bundle. A bundle declaring the older recipe fails with
`guest_incompatible`. Existing images and instances keep their pinned runtime
and prepared disk. To obtain the corrected metadata behavior for old content,
import it under a new local name with the rebuilt bundle and create a new
instance. Restarting an old instance does not convert its image again or repair
hard links already separated by earlier writes.

Images requiring SELinux labels, unsupported security or system attributes,
filesystem flags, alternate extended-attribute encodings, or unknown PAX
extensions fail before layer application. Sparse-file encodings, global PAX
headers, sockets, and other unsupported entry types are rejected. Guest
networking has a separate [contract and acceptance
evidence](networking.md). Image metadata does not grant access to host devices
or host privileges. Remaining interruption and phase closeout work is tracked
in [todo.md](../todo.md). Reproduction commands and measured results are in the
[README](development.md#verify-real-image-compatibility) and
[phase-two evidence](../verification/phase-2.md#real-image-compatibility-and-filesystem-metadata).

## Filesystem metadata

The builder accepts `SCHILY.xattr.*` PAX records with UTF-8 attribute names in
`user.*`, POSIX access and default ACL attributes, and revision-2 Linux file
capabilities. Values remain binary, including NUL, newline, and non-UTF-8 bytes.
The source inode controls the metadata shared by its hard links. Linux symlink
permission semantics apply.

Numeric ownership must be in the Linux range 0 through 4294967294.
Modification and access timestamps must be exactly representable in
nanoseconds from `-2147483648` through `9223372036.854775807` Unix seconds.
Additional fractional trailing zeroes are allowed. Signed GNU timestamps are
supported. Source change time, textual owner names, charset annotations, and
comments are advisory; they do not change runtime identity or convert file
contents.

PAX and GNU extension headers have a 1 MiB limit each. Duplicate PAX keys,
unknown required metadata, and unsupported representations fail with
`invalid_input` before unpacking. Errors while applying otherwise supported
metadata fail conversion and retain the tool's cause. See the
[profile and verification](../verification/metadata-policy.md) for the precise
scope and reproduction commands.

## Commands

| Command                                                                                | Current behavior                                                                                                                                                           |
| -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cell image import SOURCE --name NAME`                                                 | Uploads local content, waits for preparation, and prints the local name.                                                                                                   |
| `cell image import SOURCE --name NAME --request-id UUID`                               | Reuses the original operation when its input matches. Changed input with the same request ID fails.                                                                        |
| `cell image ls --json`                                                                 | Lists local names and their preparation state.                                                                                                                             |
| `cell image usage --json`                                                              | Reports charged cache bytes, reserved bytes, object counts, receipts, and the node limit.                                                                                  |
| `cell image prune`                                                                     | Removes unreferenced cache data while retaining named images.                                                                                                              |
| `cell image prune --all`                                                               | Also removes unused named images and their aliases. Retained instances and live operations stay protected.                                                                 |
| `cell image prune --request-id UUID --json`                                            | Starts or observes one durable collection operation. Changed policy with the same ID fails.                                                                                |
| `cell image inspect NAME_OR_PREPARATION_ID`                                            | Reports source reference and archive, OCI manifest, platform, preparation and attempt IDs, process defaults, prepared identity, cleanup state, and referenced cache usage. |
| `cell pull IMAGE`                                                                      | Fetches and prepares an anonymous registry image on the selected node.                                                                                                     |
| `cell run NAME`                                                                        | Runs a local image or registry reference with a generated instance name, acquiring missing registry content automatically.                                                 |
| `cell run --pull never NAME`                                                           | Starts no registry acquisition and fails if local content is absent.                                                                                                       |
| `cell inspect --request UUID`                                                          | Reads the original run request or its committed creation.                                                                                                                  |
| `cell cancel UUID`                                                                     | Prevents a waiting run request from creating an application instance.                                                                                                      |
| `cell run --request-id UUID NAME`                                                      | Reuses the original creation when launch input matches, before consulting current image names.                                                                             |
| `cell run --name INSTANCE NAME -- ARG...`                                              | Replaces the image command arguments.                                                                                                                                      |
| `cell run --entrypoint EXECUTABLE NAME -- ARG...`                                      | Replaces the entrypoint and clears the image command.                                                                                                                      |
| `cell run --entrypoint '' NAME -- EXECUTABLE ARG...`                                   | Clears the image entrypoint and command.                                                                                                                                   |
| `cell run --env KEY=VALUE NAME`                                                        | Overrides one environment default. The option is repeatable.                                                                                                               |
| `cell run --user USER[:GROUP] --workdir /PATH NAME`                                    | Overrides image identity and working directory.                                                                                                                            |
| `cell run --stop-signal SIGNAL NAME`                                                   | Overrides the image stop signal.                                                                                                                                           |
| `cell exec INSTANCE -- COMMAND...`                                                     | Inherits the instance's resolved identity, groups, directory, and environment.                                                                                             |
| `cell exec --user USER[:GROUP] --workdir /PATH --env KEY=VALUE INSTANCE -- COMMAND...` | Overrides settings for this exec only.                                                                                                                                     |

Arguments remain an array. Shell syntax has meaning only when the selected executable is a shell. Without overrides, the command is image `Entrypoint` followed by image `Cmd`. Empty resolved commands fail before instance creation. The last value wins for duplicate environment keys. Empty values are preserved, and host environment variables are not inherited.

## Image inspection

`cell image inspect` returns JSON. Existing `name` and `preparation` fields keep
their locations. A name selects its current catalog entry. A preparation UUID
selects retained operation history when no exact catalog alias has that name.
This makes completed and evicted operations inspectable after pruning removes
their aliases.

```sh
cell image inspect hello
cell image inspect docker.io/library/alpine:latest
cell image inspect PREPARATION_UUID
```

`source_reference` reports the normalized registry alias when applicable,
otherwise the preparation's original registry reference or selected OCI layout
annotation. It is `null` when no such reference was recorded. The source archive
digest remains in `preparation.request.archive`, and the resolved manifest is
in `preparation.resolution.manifest`. The prepared identity remains in
`preparation.state.image.id` for a completed operation.

`target_platform` is the backend's `linux/amd64` selection. `platform` is `null`
until image resolution establishes the platform. A completed or evicted record
retains its resolved platform. Preparation state, stage, failure reason, and
cleanup remain in `preparation`.

`cache.source_archive.state` is `present`, `missing`, or `unavailable`.
`cache.prepared.state` is `no_result`, `present`, `missing`, or `unavailable`.
Unavailable metadata includes a diagnostic and makes `cache.footprint` null.
A missing prepared directory leaves its retained result intact. Historical
`preparation.availability` and observed file presence are separate facts.

The footprint reports logical `bytes`, 4 KiB-rounded `charged_bytes`, and
distinct inode `objects` for the present source archive, prepared manifest,
and declared artifacts. Its prepared subtotal excludes the source archive.
Shared hard links count once within a footprint. Footprints across aliases or
images can overlap, so adding them does not give node usage or bytes a prune
would free. Use `cell image usage --json` for node quota and reservations.

Inspection reads at most 64 KiB of prepared metadata and checks file types and
lengths. It does not hash application disks. A `present` cache observation does
not establish content integrity; application startup verifies hashes before
boot. See [inspection acceptance](../verification/image-inspection.md) for cache
damage, metadata bounds, registry aliases, and eviction checks.

## Failure diagnostics

Failed preparation and pull records include `state.category` alongside the
existing `state.reason`. The CLI includes that category in image-operation
errors, such as `image preparation [invalid_input]: ...`.

| Category              | Meaning                                                                                                       |
| --------------------- | ------------------------------------------------------------------------------------------------------------- |
| `invalid_input`       | Image parsing, required metadata, or content integrity checks failed.                                         |
| `content_unavailable` | Required registry or cached content could not be acquired.                                                    |
| `guest_incompatible`  | The image platform or configured guest-bundle version is unsupported.                                         |
| `conversion_failed`   | Builder execution, unpacking, filesystem creation, or publication failed without a more specific known cause. |
| `resource_limit`      | A known storage or memory limit prevented completion.                                                         |
| `deadline_exceeded`   | A bounded operation reached its deadline.                                                                     |
| `interrupted`         | A supervisor, acquisition worker, or host disappeared during the operation.                                   |
| `unknown_outcome`     | The underlying execution cannot be established safely.                                                        |
| `unclassified`        | An older guest or stored record supplied only a human diagnostic.                                             |

Categories come from typed failures and operation state. The host does not
guess them from error-message wording. New builder guests emit an additional
failure report with their attempt ID. Older guests keep working; their text
failures remain `unclassified`. Rebuild the guest bundle with
`scripts/build_builder.py` to enable the new builder reports. Existing stored
records remain readable without changing their original outcome or reason.

Image preparation is separate from application startup. A confirmed failure
to execute the application reports `application launch failed`; a failure
during guest boot reports `guest boot failed`. The CLI reads the failed
operation's pinned attempt to establish that stage. A later instance attempt
does not replace the original diagnosis.

An application that starts and exits nonzero keeps its actual exit status.
For example, `exit 23` returns 23 and records a stopped application with code 23. It does not become an image-preparation or launch error. Unknown outcomes
remain distinct from confirmed exits.

A category does not grant permission to repeat an uncertain operation. Retry
the original request ID to recover its original result. After correcting a
confirmed failure, use a new request ID for a new attempt. See
[diagnostic acceptance](../verification/image-diagnostics.md) for malformed
archives, incompatible platforms and bundles, unpacker errors, registry
failures, quota exhaustion, timeout, legacy records, and application exits.

## Process settings

The guest resolves named users and groups from the application's `/etc/passwd` and `/etc/group`. Numeric `UID:GID` needs neither file. Account lookup follows absolute symlinks inside the application root and rejects paths through procfs magic links. Account files must be regular UTF-8 files of at most 512 KiB each. Unknown named users or groups fail application launch. IDs equal to `4294967295` are invalid.

Without an explicit group, a matching passwd entry supplies the primary GID, and group memberships supply up to 128 supplementary GIDs. An explicit group suppresses supplementary memberships. These rules follow the [OCI image user configuration](https://github.com/opencontainers/image-spec/blob/v1.1.1/config.md#properties). An explicit numeric UID with no matching passwd entry uses GID 0 and no supplementary groups, matching [Docker's documented primary-group behavior](https://docs.docker.com/reference/dockerfile/#user). Lookup failures never substitute UID 0.

The child enters the application root, replaces supplementary groups, sets its primary GID and UID, and then enters its working directory. Missing directories and permission failures are launch errors. The agent remains outside the application root. Images need no shell, agent binary, or management libraries.

Exec inherits the identity resolved at main-process launch. Changing an account file does not change inherited exec credentials. An explicit exec user override performs a new image-local lookup. Environment and directory overrides affect that exec only. Retrying an exec request with changed arguments or overrides fails without creating another process.

Stop signals accept decimal Linux signal numbers 1 through 31 or standard uppercase names, with an optional `SIG` prefix. `SIGTERM` is the default. Realtime signals are unsupported. The agent signals the application process group, then forces termination after the grace period. The supervisor retains its independent forced-VMM deadline.

Image port, volume, and health declarations do not publish ports, attach storage, grant host privileges, or establish application readiness. Imported images have no readiness probe by default. A running process remains distinct from an application with confirmed readiness. The development prepared fixture explicitly declares a file probe. Ordinary startup preserves image-owned files such as `/ready`.

Nonempty mandatory OS feature lists are rejected during image validation. Programs requiring absent guest kernel features or libraries can still fail at launch or execution.

## Creation retries

For a cached image, the daemon commits the original launch input and its resolved instance configuration together. For a missing image, it first commits a run request with a name reservation and immutable child pull identity. That child pins the source digest before layer transfer. The daemon then commits parent completion, the instance, and its original creation operation atomically after preparation. The resolved snapshot includes the selected OCI manifest, prepared image ID, arguments, environment, process settings, and resources. Inspection exposes the original input under `creation_input.run`, the OCI digest under `creation_input.manifest`, and the prepared identity under `spec.image`.

A matching `--request-id` observes the original waiting request, or returns its original instance, VM attempt, and creation operation after creation. The daemon checks that record before reading current image names or cache files. Daemon restart, image eviction, image-name reuse, and instance-name reuse do not change the request's selection. A failed creation remains failed. A retry never restarts a stopped or removed instance.

The comparison includes the instance name, requested image name, command, entrypoint, explicit environment, optional process overrides, resources, and pull policy. Changing any of them returns HTTP 409 without launching another attempt. An explicitly supplied default differs from an omitted override. Environment duplicates compare by their final values, and signal spellings compare by their parsed signal number. Attached output and `--detach` are observation preferences and can change between retries. Generated instance names remain stable when the caller reuses a request ID.

A detached retry of a completed creation can return its original name after removal. An attached retry then reports that logs and the application outcome are unavailable. It does not rerun the workload to produce output. The CLI prints the original instance UUID on stderr. Use that UUID to inspect an old request after its instance name has been reused.

Named launches use `POST /v1/runs` with `request_id` and `run` fields. The daemon applies image defaults and validates the resolved specification before committing the instance. Missing sources have a separately inspectable request before that point. See [automatic acquisition](registry.md#automatic-acquisition-during-run) for waiting, offline policy, and cancellation. `POST /v1/instances` accepts a fully resolved specification and remains the input for `--prepared` and direct API clients. Both use the same creation transaction and worker lifecycle. A request ID cannot switch between these input forms. Prepared development input still reads and transfers local artifacts on the client before sending its resolved request.

The controller database schema is listed in [protocol versions](versions.md). It upgrades older records without inventing original image names, child jobs, published bindings, public egress, or volume references. Inspection reports `creation_input: null` for older resolved requests, and their original resolved API input remains retryable. Missing pull policy defaults to `missing`. A named request cannot claim an older resolved request ID. Older daemons reject upgraded state before serving. The worker journal guards supervisor ownership, retained disks, and named-volume attachments; image catalog schema 2 remains unchanged.

## Prepared metadata

The [automatic-removal policy](auto-remove.md) belongs to the original run and
resolved instance configuration. It does not change reusable filesystem assets
or guest capabilities. The controller schema and worker journal also
protect completion receipts and cleanup ordering.

[Automatic restart](restart.md) is also immutable run input, separate from the
reusable image. A retry retains its original image selection and does not refresh
a tag. The default remains `never`; incompatible automatic restart and removal
policies are rejected before acquisition.

The application guest protocol and prepared-image schema are version 2. Trusted guest bundles use the [current bundle schema](versions.md) and declare builder control protocol version 2, TCP forwarding and egress capabilities 1, and the materialization recipe. Prepared metadata includes process defaults separately from filesystem artifacts and optional forwarding and egress capabilities. Older prepared images can run with `--egress none` and without published ports. Public egress and publications require their respective capability 1. Both named images and `--prepared` resolve into the same persisted instance specification. Incompatible prepared metadata and bundles are rejected before boot. Rebuild older guest bundles with `scripts/build_builder.py`. Version-1 prepared fixtures also require regeneration. See [networking](networking.md) for the publication contract. HTTP readiness and publication controlled by a file check require readiness capability 1. See [application readiness](readiness.md) for pinned-runtime compatibility.

[Named-volume](volumes.md) mounts additionally require the optional
`volume_mount_version: 1` capability in prepared metadata and guest assets.
Images without it remain usable without volume mounts. Rebuilding the guest
bundle changes conversion identity so old cached runtimes do not acquire a
capability they lack.

`--prepared PATH` remains a development input for trusted fixtures. It shares the instance lifecycle with named images. It does not support the new entrypoint override flag.

`cell pull IMAGE` prepares a registry image. `cell run REGISTRY/IMAGE@sha256:DIGEST` uses its prepared immutable reference. See [registry support](registry.md) for acquisition, normalization, limits, and retry behavior. A missing registry image is acquired automatically with the default `--pull missing` policy.

## Preparation and limits

The daemon selects a trusted guest bundle through `daemon --guest-assets PATH` or `CELL_GUEST_ASSETS`. The bundle contains separately built kernel, builder, and application-runtime artifacts. The locked flake supplies static `umoci` 0.6.0 and e2fsprogs 1.47.4. Rust uses the host toolchain. The builder uses `umoci raw unpack` to materialize files without generating an OCI runtime bundle or resolving application users during conversion.

Each preparation has an operation ID and a separate builder attempt ID. Builders receive an opaque input disk, a work disk, and an output disk. They have no network device, registry credentials, or host filesystem mounts.

| Resource                             | Current limit                                                                                 |
| ------------------------------------ | --------------------------------------------------------------------------------------------- |
| Encoded input archive                | 512 MiB                                                                                       |
| Expanded layer stream bytes          | 1 GiB                                                                                         |
| Layer entries and materialized files | 100,000 each                                                                                  |
| Layers                               | 128                                                                                           |
| Individual OCI JSON document         | 1 MiB                                                                                         |
| Process defaults                     | 32 KiB                                                                                        |
| Builder CPU and guest RAM            | 1 vCPU, 256 MiB                                                                               |
| Builder memory admission reservation | 384 MiB                                                                                       |
| Active builders per node             | 2 by default; `daemon --builder-concurrency 1..=4`                                            |
| Work disk and maximum output disk    | 512 MiB each                                                                                  |
| Published output disk                | Estimated from contents, rounded to MiB, minimum 32 MiB                                       |
| VMM execution deadline               | 180 seconds                                                                                   |
| Host scratch formatter deadline      | 60 seconds per invocation                                                                     |
| Complete preparation worker deadline | 300 seconds, including host copying, allocation, hashing, publication, and descendant reaping |
| Retained builder serial log          | 64 KiB                                                                                        |
| External-tool diagnostic tail        | 4 KiB before control-character escaping                                                       |

[Combined resource verification](../verification/preparation-resource-refresh.md)
records malformed-input limits, shared application/builder admission, bounded
concurrency, and both complete 300-second deadline cases against the retained
native package and current fault executable.

Work storage can fill before an expanded-stream limit is reached. Preparation fails rather than exceeding its assigned disks. The output filesystem reserves inode, directory, journal, and free-block space. Materialization failures remain explicit errors.

Application and builder admission share memory and future disk reservations,
including active file-management and volume-provisioning jobs. Pending
application disks can keep a builder queued; active or unknown builders can
prevent a new application from fitting. Allocated application backing already
reduces free space and is not reserved twice. Both paths retain 512 MiB of
host headroom. Unreadable ownership blocks new admission while existing stop
and request replay remain available. See [shared-admission qualification](../verification/builder-admission.md).
`image usage` reports cache quota and transfer leases, which are separate from
these VM admission budgets.

New artifact uploads reserve their complete staging allocation through the
same controller. Preallocated blocks replace the future promise before
streaming begins. Cached artifacts are pinned and verified without a staging
copy, so replay can proceed without new disk admission. Incoming bytes still
require checksum validation. The 120-second HTTP deadline includes allocation
and publication; a timed-out blocking allocation retains its budget and
transfer permit until it ends. Shutdown keeps exclusive node ownership through
those tasks. See [upload admission qualification](../verification/upload-admission.md).

Host scratch formatting has a separate child-process receipt and timeout.
New preparations have an independent lifetime guard and a 300-second total
budget. Controller restart preserves the original guard, worker, and deadline.
The guard reaps the worker and descendants before authorizing cleanup. Its
deadline overrides a worker's saved ready snapshot. If the guard disappears
without confirming termination, recovery stops recorded processes and retains
an unknown operation and its resources. Existing preparations without a guard
retain their original phase deadlines and recovery rules. See
[pipeline supervision](../verification/builder-pipeline.md) and
[formatter verification](../verification/builder-formatter.md) for the full
deadline tests and resource-limit regressions. These limits exclude uploads,
registry acquisition, queue waiting, and application execution.

External-tool failures retain the tool name, exit status, and bounded stderr tail in the preparation error returned by the CLI. Control characters are escaped. Larger stderr streams are drained while retaining the tail, so diagnostics do not grow without a bound or block the tool on a full pipe. Rebuild the trusted guest bundle to use the updated error reporting; its artifact fingerprint distinguishes the new builder without changing the bundle schema or materialization recipe.

Focused layer checks verify root confinement for absolute and parent-relative symlinks, symlink chains, hard links targeting outside the image, and rooted or parent-containing member paths. The pinned unpacker anchors the successful cases inside the application root and rejects hard-link targets absent there. A trusted in-guest wrapper verifies that files outside that root remain unchanged. The production 180-second builder deadline also terminates a stopped VMM after daemon loss. See [the verification evidence](../verification/phase-2.md#supervisor-sessions-builder-timeout-and-layer-confinement) for the tested cases and asset identities.

The host requires a matching result, a commit marker, and confirmed VMM termination before trimming, hashing, and publishing output. Publication uses immutable content-addressed files. Application startup rechecks artifact hashes in its independent supervisor before creating a VMM. Hashing and private-disk formatting do not run in the controller's reconciliation thread.

## Cache identities and recovery

The source archive digest, selected OCI manifest digest, prepared manifest ID, local name, instance ID, and attempt ID have distinct meanings. Application launch overrides belong to the instance and do not modify its cached filesystem.

Identical archive uploads and reference selections share one preparation operation. For different archive encodings, the builder validates the source and sends its selected manifest digest before applying layers. The supervisor persists this resolution, claims the canonical conversion, and chooses materialization or verified cache reuse.

Unrelated preparations can progress independently within the node's builder
limit. Each admitted or uncertain preparation reserves 384 MiB and its full
temporary disk allowance. Admission counts those reservations alongside
application and management resources and checks host memory and free space.
A builder waiting for another conversion's lock still occupies a slot.

Registry acquisition reserves 256 MiB of host memory and 2 GiB of temporary
disk in the same admission model. Queued pulls start no network work until
capacity is available. The full reservations survive its completion event
until the actual acquisition thread ends. The acquired archive keeps its GC
pin through that join and persistence of its pull record, which protects it
until preparation accepts the archive. See [registry limits](registry.md#transport-policy-and-limits).

Restarting with a lower builder limit adopts existing work. It admits no new
builder until the active count falls below that limit. This setting belongs
to the daemon invocation; include it in the service command when overriding
the default. [Concurrency acceptance](../verification/builder-concurrency.md)
covers real builder VMs, shared conversion, and recovery with a lower limit.

The conversion key includes the OCI manifest digest, Linux `amd64` platform, kernel and runtime identities, builder identity, preparer version, protocol versions, ext4 block size, and output-size settings. Output disk digests remain separate from that key. The current recipe is `cell-builder-0.1.0/umoci-0.6.0/ext4-8`.

Different encodings of the same image can have separate validation operations and builder attempts while sharing one prepared image. A cache hit skips layer application and output formatting. It still validates every source blob and DiffID, and the host verifies cached prepared metadata and artifact checksums. A conversion lock remains held until the operation's final result is durable.

Inspection reports the pinned digest and conversion key under `preparation.resolution`. `preparation.state.cache_hit` describes whether that preparation operation reused a canonical result. Older records can lack a canonical resolution. Their identity is not inferred from incomplete metadata.

A local name cannot replace an existing healthy image. A failed name can be reused with a new import request. Retrying the original failed request returns its original failure. Removing an instance preserves reusable source and prepared artifacts until explicit pruning. A completed operation retains its result and IDs after eviction, with `preparation.availability` set to `evicted`. Pruning removes aliases for evicted images. Retrying the original import reports the eviction. A new request can prepare the image again.

Imports persist before launching the builder. A client disconnect does not cancel a persisted import. Daemon restarts adopt independently running preparation supervisors. A completed result becomes ready only after its owner exits. Cleanup waits for termination confirmation. An uncertain spawn result retains its resources and reports an unknown outcome.

An interrupted preparation never silently launches the same claimed attempt again. After a confirmed failure, a new request can create a fresh attempt. A fully committed canonical result remains reusable if its owner dies before the import operation becomes ready. Automated tests cover daemon loss during allocation, resolution, and publication, owner loss after canonical commit, and application stop during disk preparation. The cache checks below also cover quota exhaustion and races with publication. Additional crash boundaries and broader concurrent workloads remain to be qualified.

Creation retries consult their durable input before checking image availability. Named CLI requests retain the original selection after cache eviction or name reuse. A new creation still requires an available image. See [creation retries](#creation-retries) for the input and upgrade contracts.

## Cache limits and collection

A new node has an 8 GiB cache limit. `daemon --cache-limit-mib MIB` changes the persisted limit. Omitting the flag preserves it across restarts. The supported range is greater than zero through 1 TiB. A lower limit can leave existing content above quota. New storage growth then fails until pruning or a limit increase provides space. Duplicate publication can still reuse existing files.

Accounting charges each file length rounded up to 4 KiB and counts each inode once across canonical artifacts and prepared-image hard links. It is not a measurement of allocated filesystem blocks. The cache also limits stored file objects to 65,536 and outstanding writer or transfer receipts to 4,096. State databases, operation history, conversion lock directories, guest bundles, and private instance disks are outside this cache quota. Upload staging and builder disks retain their separate size, concurrency, and free-space admission limits.

Uploads reserve their declared publication bytes before accepting the body. A builder reserves the actual output artifacts and prepared metadata after its VMM exits, before cache publication. Reservations include files not yet published. Duplicate publication verifies the existing content and preserves its inode. Direct cache publication returns HTTP 507 when quota is exhausted. Admitted preparation and pull jobs record quota failures on their operations. A failed preparation preserves its original outcome; increasing the limit requires a new import request to try again.

Each writer owns a separate lease directory. Active uploads have a 120-second absolute deadline. A live image-pipeline publisher keeps its reservation until it finishes or dies. Registry acquisition uses these process-lifetime leases and also retains committed source identities as pruning roots across daemon restart. Completed transfers retain pins for 60 seconds while the client submits its next mutation. The client sends `X-Cell-Transfer` with the session UUID. A durable import or creation consumes the completed receipts for that session. Direct API clients can call `POST /v1/transfers/UUID/release` to release completed receipts. This endpoint does not cancel active writers. Expired receipts and dead owners are reaped under the accounting lock.

Pruning protects all retained instances, including stopped and failed instances, supervisor configurations, active preparation sources and ready snapshots, pending registry selections, ready children owned by waiting run requests, handoffs, writer leases, and conversions owned by another process. Normal pruning also retains named images. `--all` permits eviction of unused named images. Collection refreshes preparation snapshots after claiming conversion locks, so a cache hit that completes during planning retains its reference.

One pruning operation runs at a time. Its request ID and deletion plan are durable before catalog eviction or deletion of cached artifacts. A client disconnect leaves it running. After daemon loss, recovery rechecks current references and resumes the original plan before accepting new API mutations. Retry a disconnected CLI command with the same request ID and policy. The API exposes `POST /v1/cache/prunes` and `GET /v1/cache/prunes/UUID` for starting and inspecting operations. Completed retries return the original result without collecting newly unreferenced files. The byte result reports the net decrease in charged cache usage from the operation's initial accounting snapshot.

Collection holds the cache accounting lock while it captures references and removes files. New creation and image-import mutations return HTTP 503 while that lock is busy. They can retry without allocating a partial instance or job. Filesystem walks and deletion run outside the controller thread, so lifecycle reads and stop remain available. Collection deletes canonical conversion records before prepared metadata and artifacts. It preserves lock files so concurrent waiters retain the same lock inode. Instance disks and unrelated host paths are outside its deletion set.

Finish older image-preparation helpers before upgrading from a version without cache reservations. The daemon refuses the upgrade while an older helper can still publish. Running application supervisors can continue across this upgrade.

See [phase-two verification](../verification/phase-2.md) for commands and recorded results. Jailed execution qualification is deferred.

Current controller and worker schema versions are listed in [protocol versions](versions.md).
