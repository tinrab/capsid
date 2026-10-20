# Refactor workspace tests

The command `cargo test --workspace --all-features --locked` completed successfully
with 447 tests passed, zero failures, and 1 ignored native VM test. The suite
ran with its normal parallel test execution. Doc-test targets also passed.

The ignored test requires KVM, `CELL_NATIVE_CELL`, `CELL_NATIVE_ASSETS`, and native
VMM binaries. Standalone Python acceptance drivers and Clippy were not run.

## Lock lifetime fix

The first run failed a proxy credential-recovery test with an enrollment-lock
conflict. That test passed in isolation. A new regression test reproduced a lock
remaining held after its owner closed the file while another descriptor retained
the same open file description.

The enrollment lock now has a guard that explicitly unlocks on drop. The regression
test confirms both exclusion while the owner is active and reacquisition after
its release while the duplicate descriptor remains open. The full parallel suite
passes with this fix.

The retained log and machine-readable report are in
[`workspace-tests-7nt_c6zx`](../.artifacts/workspace-tests-7nt_c6zx/report.json).
These results cover source tests; retained portable-release qualification remains
specific to its original artifacts.
