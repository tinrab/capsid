# Automatic instance removal

`cell run --rm IMAGE` removes the instance's writable disk and execution files
after its application ends and the worker confirms that its processes have
terminated. Cached images and named volumes remain available.

```sh
cell run --rm alpine:latest -- echo hello
cell run --rm -d --name temporary IMAGE
cell volume create retained --size 1GiB
cell run --rm --mount volume=retained,target=/data IMAGE
```

Foreground execution prints application output on stdout, reports progress on
stderr, and returns the actual application exit code. Signal termination maps
to `128 + signal`, as for ordinary runs. A foreground command waits for automatic
cleanup before returning. `-d` returns after confirmed application launch; the
daemon owns subsequent cleanup. Losing the CLI does not stop the application
or cancel its cleanup policy. Ordinary `run` continues retaining stopped files.

## Completion and retries

The CLI prints the request, instance, and attempt UUIDs on stderr. After removal,
the instance name becomes reusable. Its old UUID still selects its original
completion:

```sh
cell inspect INSTANCE_UUID
cell attempts INSTANCE_UUID
cell logs INSTANCE_UUID
cell logs INSTANCE_UUID --serial
```

Inspection shows `observed: removed` for cleanup and a separate `completion`
with the final attempt's stopped or failed observation. Startup failure keeps
its stage and diagnostic. The final application outcome is absent if Cell did
not observe an actual exit. That case remains unknown and maps to CLI status
125 when following a stopped attempt; it never becomes an invented success.
Recovery also preserves previously known exit codes and startup failures when
processing weaker termination observations from prior-boot records.

A repeated `run --rm --request-id UUID` with the same original input returns
the original output and outcome without running again. This also works after
name reuse, image alias changes, controller restart, and image-cache eviction.
Changing `--rm` or another launch input conflicts with the original request.
A new execution requires a fresh request UUID. `start` cannot restart an
instance created with automatic removal.

The explicit `--prepared` development path still needs its original local
fixture and resolvable mounts when retried. If those inputs have disappeared,
read the completion through the original instance UUID.

Unknown executions keep their files and references. Automatic removal does not
guess that an unobserved VM exited or kill a surviving VM to finish cleanup.
Use explicit `stop` to establish termination, then the persisted policy can
finish removal. Explicit `rm` continues using its existing termination checks.

## Bounded output

The worker saves a completion receipt before requesting automatic removal.
Metadata and removal intent commit in one SQLite transaction. Interrupted
cleanup resumes through the normal removal operation and never reruns the app.

Each receipt retains up to 64 KiB of application output and 64 KiB of serial
output. A node keeps tails for its latest 128 automatic and service-removal
completions, bounded
to 16 MiB of raw content plus SQLite overhead. This is shared node retention,
independent of how many clients attach. It is not an unlimited log archive.
Older tails are evicted while their final offsets and observed outcomes remain.
Reading an evicted or truncated window reports truncation on stderr and still
returns the actual recorded outcome. Offset-based reads keep their normal
semantics.

Disks, jails, and attempt directories are collected independently of client
acknowledgements or timers. `--rm` therefore does not keep private files alive
for a paused or disconnected reader. Named-volume references are released only
after collection; named-volume data is removed only by `cell volume rm`.

## Compatibility

The original run input and resolved specification persist `auto_remove: true`.
Older records default to false, preserving their retention behavior. The controller schema protects the policy and completion receipts. The worker journal
protects cleanup ordering. Older executables reject upgraded state.

`--rm` accepts the default `never` restart policy. Combining automatic removal
with `on-failure` or `unless-stopped` fails before acquisition. See
[automatic restart](restart.md).

The health API advertises `auto_remove_version: 1`. A current CLI rejects an
older daemon before acquisition when `--rm` is requested. Application and guest
protocols are unchanged; the feature needs no new guest capability.

See [the design](auto-remove-design.md) and
[automatic-removal verification](../verification/auto-remove.md) for the decision,
acceptance driver, failure boundaries, and measured evidence.

Current controller and worker schema versions are listed in [protocol versions](versions.md).
