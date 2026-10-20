# Lost replies during cross-kernel deployment and scaling

The portable package passes eight cluster workflow checks across the host and an
isolated Linux VM. Two checks deliberately lose successful deployment and scaling
replies. Retrying each original request preserves its workload, revision,
generation, replica count, and application launch markers.

The archive is the existing
`.artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz`, SHA-256
`2e6f8dd9d1084dba61554a7f79535710bbb2ed131ea835e76defb5d482112226`.
Its executable and all 173 Rust source files and ten Cargo inputs are unchanged
from the package that passed 406 Rust tests and Clippy. This exercise changes the
acceptance tools and does not rebuild the application.

## Fault boundary

`scripts/reply_drop.py` creates a private Unix socket in the owned fixture. It
forwards real CLI requests to the actual controller. For one selected operation,
it reads the complete successful upstream reply, records its checksum and
accepted identities, then closes the downstream connection without returning
that reply. The CLI must fail, and the controller has already committed the
request. Health checks and other requests pass through normally.

The first fault targets `POST /v1/workloads`. The second targets the service's
scale endpoint. Each retry uses the same request UUID through the ordinary
controller socket. The driver checks unchanged declaration bytes and:

- Deployment keeps the accepted workload, revision, and generation, with one
  remote replica and one application launch marker.
- Scaling keeps the accepted workload, revision, generation, and template
  generation. Exactly two replicas run across the two kernels. The original
  attempt survives and both private files contain exactly one launch marker.
- Controller SIGKILL and declaration replay retain both actual VMM identities.
- Worker-agent loss preserves remote execution while scale-to-zero waits for
  termination proof. Reconnect confirms termination and removes private disks.

These eight checks fault the client API reply. Separate
[worker-control checks](worker-control-loss.md) now drop committed command and
observation replies. Neither exercise injects reordered worker observations. Worker control and image transfer still
use direct authenticated TLS between the independent kernels; SSH only manages
the fixture. Both kernels use real KVM, and the VM has no host filesystem shares.
The source and worker share physical hardware, so physical-host pilot testing
remains open.

## Run and evidence

Use the existing cross-host acceptance driver with a dedicated worker:

```sh
uv run --offline python scripts/test_cluster_hosts.py \
  --archive .artifacts/remote-volume-recovery-release/cell-linux-amd64.tar.gz \
  --ssh-config /path/to/ssh-config --worker-host cell-test-worker \
  --controller-endpoint 192.168.1.3:9443 \
  --topology virtual --lost-replies --diagnostic-unjailed \
  --report-dir /var/tmp/cell-cluster-lost-replies-report
```

The SSH configuration must pin the worker host key. Select `--topology physical`
only for independently owned physical pilot hosts; the driver rejects detected
virtual machines in that mode.

Final evidence is under `.artifacts/cluster-lost-replies/native/`. An earlier
passing run before the generation assertions is retained under
`before-generation-checks/`; its checks are not counted again. Each run records
upstream success and client failure, request and response hashes, workload and
revision identities, boot identities, and actual process observations.

Independent SSH readback found no surviving recorded remote processes, worker
fixture roots, worker units, or host filesystem shares. The owned QEMU process
ended, and its disk, temporary store image, and private SSH key were removed.
Local process identities are checked directly after cleanup. The rerunnable
`.artifacts/cluster-lost-replies/audit.py` verifies these records and freezes the
exact source inputs. Broader delayed-delivery, physical fault, and cluster
recovery cases remain in [the pilot matrix](cluster-pilot.md#remaining-pilot-matrix).
