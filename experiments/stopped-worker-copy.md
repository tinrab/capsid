# Stopped copy on an enrolled worker

Status: the public CLI, durable controller grant, worker actor, staged transfer,
and grant-scoped runtime artifact delivery are connected. Workers advertise
`management_version = 1`. Controller and worker schemas are 30 and 20. See
[stopped remote copy verification](../verification/remote-stopped-copy.md) for
package qualification and its limits.

| Design                                                       | Recovery and ordering                                                                                                                                 | Decision      |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| Start a helper directly from an attachment RPC               | The controller can restart or remove the application while the helper still owns its disk. A lost RPC leaves no durable cleanup obligation.           | Reject.       |
| Keep helper ownership only in the worker                     | Disk leases prevent two writers, but controller admission and retries can commit conflicting application work without knowing the helper reservation. | Insufficient. |
| Deliver a management intent through the accepted command log | Both sides retain the helper ID, request binding, resource reservation, deadline, and termination obligation.                                         | Use this.     |

Management intent is separate from the application attempt. It names its own
helper attempt, the original application attempt, external copy request, action
digest, fixed expiry, and optional pinned management-runtime image. Empty fields
stay absent from existing execution messages. A capability gates new intents;
schema versions fence older executables from ignoring accepted helper ownership.

The worker's existing management scheduler owns bootstrap, disk leases, stop,
and cleanup. A worker-local actor also handles transfer requests. It stages the
snapshot on that worker, closes the helper, verifies termination and cleanup,
and waits for controller acknowledgement before reporting copy success.
Application state, entrypoint, and exit result stay unchanged.

The controller blocks application starts and removal until helper termination
proof is accepted. Confirmed payloads may then finish streaming from immutable
scratch snapshots. Admission counts the maximum of the application reservation
and its replacement helper, plus separate scratch storage. This permits a
one-CPU worker to manage its stopped one-CPU application. At most two helper
jobs exist per worker, and only one live helper can own an instance disk.

Controller-selected management assets are a content-addressed prepared-image
variant retaining the original application filesystem. The existing verified
artifact cache can install it. Asset requests require the corresponding
management grant; they cannot select arbitrary controller files.

Agent restart closes recovered helpers and retains termination proof before
garbage collection. No helper ID can become an application attempt or be reused
after retirement. Expired or abandoned requests converge to cleanup, including
requests accepted before any supervisor launch. A missing recovery record is
an ownership error, never evidence that a VM was not launched.
