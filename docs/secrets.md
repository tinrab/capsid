# Manage encrypted secret values

These commands require a CLI built from the current worktree. The retained
archives in [release status](release-status.md) do not include them. Secret
management and environment injection are implemented for local and enrolled-worker
diagnostic runtimes. Jailed-service delivery remains unfinished.
Ordinary `--env` values keep their existing persistence.

## Configure the daemon key

Create a protected directory outside the node state directory, then explicitly
create a key on the machine that runs the daemon:

```sh
install -d -m 700 "$HOME/.config/cell/keys"
cell secret keygen --output "$HOME/.config/cell/keys/host.key"
```

`keygen` operates on the invoking machine and refuses `--context` and `--socket`.
It never replaces an existing file. It prints the path, never the key bytes.
Keep the key separate from controller state and preserve it for restoration.

Start the daemon with that key:

```sh
cell --socket /path/to/api.sock daemon \
  --state-dir /path/to/node \
  --diagnostic-unjailed \
  --secret-key-file "$HOME/.config/cell/keys/host.key"
```

This uses the existing explicit diagnostic runtime. The source installer now
supports [explicit controller service key configuration](installation.md#configure-a-controller-encryption-key);
retained archives do not include it. The daemon rejects keys inside its state
directory, unsafe key permissions or links, missing keys, and keys that cannot
authenticate an existing catalogue. It loads the key at startup; hot reload and
key rotation are not implemented.

## Create and update a value

Pass the exact value through stdin. No value argument is accepted, and terminal
input is refused to prevent credential echo. Whitespace and final newlines are
preserved. The limit is 64 KiB, including for binary input.

```sh
cell --socket /path/to/api.sock secret put database < /path/to/credential
cell --socket /path/to/api.sock secret ls
cell --socket /path/to/api.sock secret inspect database
```

The commands return names and immutable references, never values. Creation
requires an unused name. To update a name, copy its current `UUID:REVISION`
reference from the output and pass it explicitly:

```sh
cell --socket /path/to/api.sock secret put database \
  --expect UUID:REVISION < /path/to/new-credential
```

An update creates a new immutable revision. Existing references keep their old
values. A stale reference causes a conflict; inspect the current metadata before
deciding whether to update it. Deletion and revision collection are not
implemented yet.

Each write prints its request ID on stderr. If the reply is lost, repeat the
same name, bytes, and `--expect` with `--request-id` set to that original ID.
Replaying an earlier creation or update returns its original reference and does
not move the current name back to an older revision. `put` and `ls` accept
`--json`; `inspect` returns JSON metadata.

The management commands use the selected local or SSH daemon endpoint through
the existing transport. Actual pinned OpenSSH acceptance covers raw binary
input, compare-and-set updates, reply-loss retries, host-key refusal, daemon
restart, and a secret-bound microVM. Select an existing SSH context explicitly:

```sh
cell --context server secret put database < /path/to/credential
cell --context server secret inspect database
```

The host key stays
on the daemon machine, and management requests cannot select a key path.
The client does not need the daemon's encryption key or VMM tools. SSH scratch
storage follows `TMPDIR`; choose an existing private RAM-backed directory when
host temporary storage is unsuitable. Its path must leave room for an OpenSSH
control socket within the host's Unix socket path limit.

## Bind a value to an application

Pass an immutable reference with `--secret-env`:

```sh
cell --socket /path/to/api.sock run -d --egress none \
  --secret-env DATABASE_PASSWORD=UUID:REVISION IMAGE
```

The binding replaces an image default for that environment name. An explicit
`--env` with the same name is rejected. References stay pinned through request
replay and explicit instance restart; updating the secret's name does not change
an existing instance. Environment values must be UTF-8, contain no NUL, and fit
4096 bytes. The management store accepts larger or binary values, which cannot
be used as environment variables.

For a workload definition, add a table of immutable selections:

```toml
[secret_environment]
DATABASE_PASSWORD = { id = "00000000-0000-4000-8000-000000000001", revision = 1 }
```

Replace the example identity with the one returned by `secret inspect`. The
definition and retained instance contain only references. The daemon resolves
the accepted current attempt and hands the values to its supervisor through an
inherited anonymous socket. The supervisor checks the instance and attempt IDs
and waits for guest readiness before sending the launch environment. A controller
outage after the handoff does not cancel that accepted launch.

For an enrolled worker, add `--node NODE_ID` to the run command. The worker must
advertise managed environment version 1 and use the explicit diagnostic runtime.
Cluster workload placement also filters for this capability. The host encryption
key stays on the controller. The worker fetches values over mTLS for its current
accepted instance, attempt, and acknowledged command, then uses the same private
supervisor socket. It retains references in its journal, never resolved values.

When delivery is unavailable, an attempt that has not launched stays pending.
For enrolled workers, `cell node status --state-dir WORKER_STATE` reports the
pending delivery reason; reconnection retries the same accepted attempt. A local
accepted workload also waits at preparation when its controller has no key.
Restarting that controller with its original `--secret-key-file` resumes the
same attempt. Stop and scale-to-zero remain available without the key.
Existing applications continue
running during controller outages. A stopped attempt cannot fetch values.

Declarations retain bindings across reapply, scaling, and rollback. Updating a
secret name alone does not change an existing workload. To deploy a new value,
change its explicit reference in the declaration and deploy that new revision.
Reusing a deployment request ID with a different reference is a conflict.

The controller uses format 36 and the worker journal uses format 23; retained
archives predate this feature. [Manual key and catalogue restoration](backup.md#back-up-managed-encryption-keys)
passes functional RAM-backed checks, including post-restore KVM. A new installed
archive and physical backup durability remain unqualified. Remote functional
acceptance uses two enrolled workers on one kernel; separate-host qualification
remains deferred.

See [implementation and verification status](../verification/managed-secrets.md)
for the current evidence and remaining work.
