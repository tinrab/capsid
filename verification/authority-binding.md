# Worker binding to accepted controller history

Worker schema 10 records the expected authority epoch in `worker.db` before the
node accepts requests. Startup checks that binding before opening or migrating
the controller database. A missing or different `controller.db.authority` blocks
startup. The controller schema remains 25 and the authority format remains 1.

The previous native release could mistake lost history for first initialization.
Restoring a schema-24 controller snapshot and deleting the independent journal
let it create replacement history. The accepted volume request disappeared.
`scripts/test_authority_binding.py` reproduces that failure against the retained
worker-9 release. Its failed baseline report records both the missing receipt
and replacement journal, with temporary state removed.

The fixed package refuses this case before changing the controller database or
creating a replacement journal. Restoring the original accepted journal then
recovers the same volume ID and request, with unchanged backing-disk bytes.
The regression uses a real named volume and the packaged executable.

The binding is an identity check, not authentication or a backup of accepted
operations. It depends on retaining the bound worker journal. It cannot detect
rollback of every independent witness or protect history lost before the node
first commits its binding. Legacy worker migration establishes that binding
before serving requests. An empty staged worker database can still initialize;
a modern database with a missing binding table or singleton row is corrupt.

## Verification

All 251 workspace tests pass with all features, and Clippy passes with warnings
denied. Six added Rust tests cover missing or foreign authority, stable repeated
binding, migration with retained worker execution records, empty staged state,
and a missing binding table or row.

The native archive is
`.artifacts/authority-binding-ready/cell-linux-amd64.tar.gz`, 37,682,457 bytes,
SHA-256 `69bc72475819f4568841d5b2acc474f1caaddacf6e34f23dee14c34dce159233`.
Its static CLI SHA-256 is
`820471a843b58f01cc159197fa8e6393129ff54cdb28fb29ec82ced646f18085`.
Firecracker 1.17.0 and the guest inputs are unchanged.

The qualification reports and frozen drivers are under
`.artifacts/authority-binding-ready`. The package passes three binding checks,
six controller recovery checks with a surviving microVM, 17 cold-restore and
inventory checks, and 13 installer format checks. None uses an executable
override. Upgrade qualification uses the actual retained controller-25,
worker-9 archive, rather than reconstructing a predecessor from current source.
All six upgrade interruption points pass, with 30 checks covering the surviving
VM and stream, installer retries, new-release execution, and downgrade refusal.
Together the native suites pass 69 checks. The independent audit verifies the
actual archive bytes and confirms all 97 recorded process identities from the
final suites and failed trials have ended. Temporary node state and duplicate
unpacked build inputs have been removed. Reports and both release archives remain.

The first upgrade trial correctly refused a worker-format downgrade. Its test
assertion accepted only the controller-format diagnostic. The driver now accepts
either component's incompatibility error and still checks that selection, unit,
controller identity, and live application stream remain unchanged.

The earlier endurance and independent-kernel transfer results apply to their
recorded packages. This change does not repeat those measurements or qualify
power loss, unreachable sources, or loss of every retained history witness.

To reproduce the new regression with a fresh report directory:

```sh
uv run python scripts/test_authority_binding.py \
	--archive .artifacts/authority-binding-ready/cell-linux-amd64.tar.gz \
	--diagnostic-unjailed --report-dir /tmp/cell-binding-report
```

The retained package audit is rerunnable with
`uv run python .artifacts/authority-binding-ready/audit.py`.
