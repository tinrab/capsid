# Concurrent-image verification

The preparation and cache concurrency checklist item now has current evidence
for overlapping imports, two cold runs of one image, and collection racing
with preparation or creation. No runtime or persistent format changed.

## Checks and retained evidence

Reports and source snapshots live in `.artifacts/preparation-ready`.

| Driver                                 | Report directory      | Passing checks |
| -------------------------------------- | --------------------- | -------------: |
| `test_auto_runs.py`, normal native CLI | `auto-normal`         |             12 |
| `test_auto_runs.py --faults`           | `auto-fault`          |             19 |
| `test_image_faults.py`                 | `image-fault`         |             18 |
| `test_builder_concurrency.py`          | `builder-concurrency` |              8 |
| `test_cache_faults.py`                 | `cache-fault`         |              7 |

The normal executable comes from the retained
[native archive](native-release-refresh.md). The fault executable was built
from the current workspace using the explicit `fault-injection` feature.
Both use the native package's verified schema-7 guest bundle.
`fault-build.log` and `normal-build.log` record building the fault executable
and restoring the normal development executable.

`audit-manifest.json` selects the first four reports by exact driver,
executable, and expected check count. The existing
[`audit_scaling_reports.py`](../scripts/audit_scaling_reports.py) passed them
with 57 completed checks and 194 unique process identities, all ended.
It checked driver and executable hashes, process identities, absent cleanup
errors, and null retained state roots. Acquisition reports additionally bind
the observer and guest-manifest hashes. The seven cache checks use opaque
prepared metadata without launching VMs; that older report has no process
ledger and is excluded from this audit. Its executable hash matches the fault
executable used by the other suites.

## Added cold-run coverage

The acquisition driver first collects the cache and verifies zero charged
bytes. It submits two distinct run requests for the same registry reference
while holding registry manifest replies. Both authenticated requests must
reach the fixture, both parent requests must remain pending, and no application
instance may exist before the gate opens.

After releasing the gate, the driver requires both pulls to select the same
preparation. Each parent receives a distinct instance using the same prepared
image and expected manifest. Both applications print `works`. Replaying each
request preserves its own instance identity. Removal and collection finish
before the driver continues.

The same case passes against the normal packaged CLI and the fault executable.
The driver now uses the existing `NodeObserver` to retain controller, builder,
guard, supervisor, formatter, and VMM identities. A recorded live process or
observer failure prevents a passing report and successful exit.

## Existing coverage rerun

The builder suite proves shared imports, independent unrelated preparation,
exclusive conversion across different transport encodings, default and
configured builder limits, and recovery under a reduced limit without
duplicate conversion. A shared prepared result runs in a real application VM.

The image fault suite verifies durable source pins, lost responses, controller
restarts during preparation and publication, collection before catalog
observation, a cache-hit publication racing collection, owner loss, and retry
semantics. The cache suite separately pauses actual collection, verifies that
both named and prepared creation are refused while its accounting lock is
held, and recovers the original collection operation after controller loss.

## Reproduce

Extract the retained native archive into `node`. Build the diagnostic fault
CLI with the host Rust toolchain:

```sh
cargo build -p cell-cli --features fault-injection --locked
nix develop --command uv run --no-project scripts/test_auto_runs.py \
	--cell target/debug/cell --assets node/share/cell/guests/builder.json \
	--faults --diagnostic-unjailed --report-dir /path/to/new-auto-fault-report
```

Run the normal variant using `node/bin/cell` and omit `--faults`. The other
drivers accept the same `--cell`, `--assets`, `--diagnostic-unjailed`, and
`--report-dir` arguments, except `test_cache_faults.py`, which needs only
`--cell` and `--report-dir`. Keep the fault executable selected for those
three drivers. Restore the normal development build afterward with
`cargo build -p cell-cli --locked`.

Python lint and formatting, Rust formatting, and diff whitespace checks pass.
The runtime source is unchanged from the retained 219-test workspace run.
This delivery closes concurrency ownership. It does not close every
preparation interruption boundary, complete image-release acceptance,
predecessor upgrades, or separate-machine qualification. The duplicate node
extraction and fault executable copy are removed after the audit to save
space; rebuilding those inputs is required to rerun that audit.
