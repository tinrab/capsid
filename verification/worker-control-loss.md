# Lost worker-control replies across separate kernels

The current portable archive passes ten cross-kernel workflow checks, including
loss of committed worker command and terminal-observation replies. The same run
also loses client deployment and scaling replies, restarts the controller, and
interrupts the remote worker agent while its VM survives.

The archive remains
`.artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz`, SHA-256
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
A subsequent [twelve-check exercise](stale-worker-observation.md) adds an old
authenticated poll replay after a new VM attempt. The ten-check results below
retain their original scope.

No runtime code or package payload changes. Its 173 workspace Rust files and ten
Cargo inputs match the package that passed 406 tests and Clippy.

## Worker protocol faults

`scripts/worker_reply_drop.py` reads complete successful responses from the real
controller before withholding selected replies from the actual worker:

- The first execution command is durably published but its delivery reply is
  lost. The worker retries. The replay retains the original instance, attempt,
  command sequence, and canonical command payload hash. That attempt boots once.
- A terminal observation with completion data is committed by the controller,
  but its acknowledgement is lost. The worker's outbox retries the same instance,
  attempt, observation sequence, and canonical observation hash. The matching
  acknowledgement retires the pending work without another VM launch.

These checks use real journals, mTLS requests, image acquisition, Firecracker,
and guest launch markers. They do not replace the worker with a mock. Controller
SIGKILL and remote-agent loss occur in the same workflow. Scale-to-zero retains
remote execution until reconnect supplies actual termination and disk removal.

The intermediary belongs to this disposable fixture. It terminates TLS on two
hops, pins the incoming worker certificate, and uses that same registered worker
certificate and private key upstream. A temporary controller-server leaf is
signed by the fixture's own CA. The owned SSH probe supplies test-worker
credentials before starting the agent and changes only its controller port on
the same host. This is not a production proxy, a new credential-export command,
or a test of end-to-end transport confidentiality. Private material remains in
owned fixture roots and is removed during cleanup; reports contain identities
and hashes rather than keys or message payloads.

Unselected HTTP traffic and upgraded attachment streams pass through. Graceful
TLS EOF is propagated as `close_notify`. The first trial exposed missing TLS
shutdown notification in this intermediary and failed an exec stream after
controller restart. The fixture was corrected, and the final ten-check run
passes without retrying that exec probe. The failed trial remains under
`.artifacts/worker-control-loss/before-tls-shutdown/` with its exact source and
cleanup evidence. Expected transport errors during deliberate controller and
agent crashes are retained separately from framing errors.

## Run and evidence

```sh
uv run --offline python scripts/test_cluster_hosts.py \
  --archive .artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --worker-host cell-test-worker \
  --controller-endpoint 192.168.1.3:9443 --topology virtual \
  --lost-replies --worker-reply-loss --diagnostic-unjailed \
  --report-dir /var/tmp/cell-worker-control-loss-report
```

Use a dedicated disposable worker and a pinned SSH host key. The worker-control
fixture currently uses the transient worker service; it cannot be combined with
`--worker-install`. Client-only reply loss remains available independently.

Final evidence is under `.artifacts/worker-control-loss/native/`.
The `worker_reply_loss` report records both lost replies and their exact replays,
including command and observation hashes. The source and worker have distinct
boot and machine identities and independent filesystems, with no host shares.
Both kernels run KVM; they share one physical computer.

Independent SSH readback confirms no surviving remote fixture processes, units,
or state. The owned QEMU process, disk, temporary store image, and fixture SSH key
were removed. Local process identities are checked directly. The rerunnable
`.artifacts/worker-control-loss/audit.py` verifies source, package, replay, and
cleanup records. Physical-host faults, packet reordering, unflushed storage
failures, and broader cluster recovery remain open in
[the pilot matrix](cluster-pilot.md#remaining-pilot-matrix).
