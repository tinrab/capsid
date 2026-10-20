# Old worker observations after an instance restart

The portable archive passes twelve cross-kernel workflow checks. The added case
resubmits a genuine old worker poll after the same retained instance has started
a new VM attempt. The controller returns HTTP 409, preserves the new attempt and
actual VMM, and continues accepting authenticated work from that worker.

The archive remains
`.artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz`, SHA-256
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
The executable, 173 workspace Rust files, and ten Cargo inputs are unchanged
from the package that passed 406 tests and Clippy. Only acceptance tools and
verification records change.

## Delayed request

The test uses the authenticated [worker-control intermediary](worker-control-loss.md)
and the actual enrolled worker's journal and credentials. After the original
cluster workload is removed, it performs these steps:

1. Run a standalone instance on the remote worker and read one boot marker from
   its private disk through guest exec.
2. Stop it and capture a real, successfully acknowledged terminal poll with
   completion data. Confirm that its original VMM has terminated.
3. Start the same instance again. Its instance UUID stays unchanged; its attempt
   and actual VMM change. The retained private disk now contains two boot markers.
4. Resubmit the captured poll over mTLS using the same registered worker
   credential. The full canonical poll, including its old delivery receipt and
   old observation, is unchanged.
5. Check HTTP 409, the unchanged new attempt, its running state, and the exact
   live VMM identity. Exec still reads exactly two boot markers. Stop and remove
   the instance, then verify actual termination and private-disk removal.

Both capture and replay record the same request hash, instance UUID, old attempt,
and observation sequence. The report separately records the new attempt and
actual VMM PID/start time. Private payloads remain in fixture memory; the report
contains hashes and selected identities.

This exercises an old authenticated application-level request arriving after a
new attempt. The old receipt and observation travel together, so it does not
isolate the observation field from receipt validation. It does not reorder raw
TCP packets or establish every stale-message variant. Physical-host fault and
broader pilot coverage remain open.

## Run and evidence

```sh
uv run --offline python scripts/test_cluster_hosts.py \
  --archive .artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --worker-host cell-test-worker \
  --controller-endpoint 192.168.1.3:9443 --topology virtual \
  --lost-replies --worker-reply-loss --stale-observations \
  --diagnostic-unjailed --report-dir /var/tmp/cell-stale-worker-report
```

Use a dedicated disposable worker and a pinned SSH host key. The control fixture
requires the transient worker service and cannot be combined with
`--worker-install`. The two kernels run actual KVM on one physical computer,
with independent filesystems and no host shares.

Final evidence is under `.artifacts/stale-worker-observation/native/`.
The twelve checks include the preceding ten client and worker reply-loss,
controller restart, worker-loss, and reconnect checks. Two added checks cover
capturing the genuine stopped observation and fencing it after a new attempt.
The `stale_attempt` and `worker_reply_loss.records` fields retain the relevant
identities and hashes.

Independent SSH readback confirms no remaining remote fixture processes, state,
units, or host filesystem shares. The owned QEMU process, disk, temporary store
image, and private SSH key were removed. Local process identities are checked
directly. `.artifacts/stale-worker-observation/audit.py` validates these records,
package identity, and frozen source inputs. The broader
[pilot matrix](cluster-pilot.md#remaining-pilot-matrix) remains open.

A subsequent [observation-only replay](stale-observation-only.md) passes thirteen
checks. It pairs the unchanged old observation with a genuine current command
receipt and gets HTTP 200 acknowledging the old sequence. The current attempt,
live VMM, and retained data remain unchanged. This reaches observation handling
independently of rejection of the old receipt. The current driver runs both cases.
