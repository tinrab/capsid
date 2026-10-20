# Enrolled worker drain verification

The CLI implements `cell cluster drain`, `drain-status`, and
`resume`. Controller schema 34 retains scheduling intent, request receipts, and
the drain operation that owns each service replacement. Worker journal 21 and
registry schema 3 are unchanged. See [the operator workflow](../docs/drain.md).

Scheduling exclusion and instance allocation share the controller transaction.
The same policy guards explicit instances, new volumes, pending explicit runs,
manual starts, and new operator-requested job runs. Original receipts remain
replayable. A later resume supersedes an earlier drain, and an earlier resume
cannot undo a later drain.

Eligible services use the existing rollout machinery with a fresh launch and
the same immutable revision. Only one replacement runs per service. Capacity
waits preserve the serving instance. Failed candidates require new operator
intent before retry. Existing rollouts and their cleanup are retained across
policy changes. Direct instances, volume data, stopped services, and completed
or uncertain jobs remain visible as blockers. Deadline expiry is observational
and does not authorize cancellation or removal.

## Native exercise

`.artifacts/node-drain-release/native-2/report.json` passed six checks with two real
worker agents, independent publishers, direct mTLS ingress, and Firecracker:

- Upgrade from controller schema 33 to 34 preserves actual VM identities, the
  publisher, a captured stream, and named-volume data. Exec waits for the worker
  to reconnect to the new controller incarnation.
- Draining excludes both explicit and scheduled placement and lists the
  retained direct instance and named volume.
- Controller SIGKILL preserves the drain policy, replacement request, publisher
  process, and captured stream while capacity is unavailable.
- A second worker receives the stateless service through normal rollout. Its
  revision and desired generation stay unchanged. The original direct
  instance, attempt, and volume data remain on the first worker.
- Replaying a drain after resume leaves scheduling enabled. A later deadline
  expires without cancelling the active job or discarding volume data.
- Completion waits for accepted instance and volume removal. The drained node
  stays excluded until an explicit resume, after which a new real VM starts.

The exercise checks the old VMM is still alive before closing its captured
stream, then confirms that VMM has ended after resource removal. All 31 recorded
process identities ended and the owned temporary root was removed.

The genuine predecessor is the remote-volume release, SHA-256
`60b1a4c1c98454f51a6e52ca69cab1cdb9b2d5752f8d671ddfb70d70f8730846`.
The qualified portable executable's SHA-256 is
`14921f852d16878d6daef32a8d52eecee3c48d598c1850568a18c70d9e3b94f2`.
There is no development executable override.

```sh
uv run --offline python scripts/test_node_drain.py \
  --archive .artifacts/node-drain-release/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-volumes-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-drain-report \
  --diagnostic-unjailed
```

The original five-check development exercise remains under
`.artifacts/node-drain/`. Its first driver trial used the wrong level of the
replica response. The initial portable trial issued exec before worker
reconnection; the corrected driver waits for the online session. Both failed
trials retain their cleanup evidence.

## Portable package

The archive is `.artifacts/node-drain-release/cell-linux-amd64.tar.gz`, with
39,704,052 bytes and SHA-256
`8238aa1f651bca973fc10b3f92e01fa6c3ecaa5dbfa7ece7cf95cac4b744536e`.
It declares controller schema 34 and worker journal 21. Only `bin/cell` differs
among the 13 payload files compared with the predecessor. Guest inputs,
Firecracker 1.17.0, the installer, and packaged helpers remain byte-identical.

| Exercise                                                       | Checks |
| -------------------------------------------------------------- | -----: |
| Node drain and live controller upgrade                         |      6 |
| Interrupted installation at all six forward upgrade boundaries |     30 |
| Fresh package with `/nix` and the checkout hidden              |      8 |
| Total                                                          |     44 |

The installer cases preserve the older VM, publisher, and stream through
interruption and retry. Fresh-package checks execute OCI preparation, HTTP,
exec, logs, copy, controller recovery, and retained start with packaged runtime
dependencies. All 82 unique recorded process identities ended. The six
installation units are absent and inactive. Owned test roots and temporary
unpacked release inputs were removed. Reports and frozen source are under
`.artifacts/node-drain-release/`.

```sh
uv run --offline python scripts/test_install.py \
  --archive .artifacts/node-drain-release/cell-linux-amd64.tar.gz \
  --older .artifacts/remote-volumes-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-drain-install-report
uv run --offline python scripts/test_release.py \
  --archive .artifacts/node-drain-release/cell-linux-amd64.tar.gz \
  --report-dir /var/tmp/cell-drain-fresh-report
```

## Store and workspace checks

The workspace passed 363 tests with one existing ignored test. Five new tests
cover atomic placement exclusion and replay, admission guards, failed
replacement ownership, job deadlines and retained outcomes, and reconstruction
after deleting the controller database projection. The final test run uses
`-- --test-threads=1` to avoid the existing ephemeral-port fixture race.
All-target, all-feature Clippy passed with warnings denied. Formatting, the new
driver's Ruff checks, and all 29 protocol-version checks passed. Logs and the
frozen source snapshot are under `.artifacts/node-drain/`.
Portable qualification reuses that evidence after comparing all 154 workspace
Rust files and their Cargo inputs against the saved hashes. No Rust source
changed while the archive was built and exercised.

The tests and native exercise use one Linux kernel in diagnostic unjailed mode.
Physical-host qualification, automatic stateless replacement after worker
failure, and the broader cluster fault
matrix remain open.
