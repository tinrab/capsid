# Remote attachment transport choices

| Design                                | Connection flow                                                                  | Consequence                                                                                            |
| ------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Direct worker listener                | Controller dials an advertised worker address                                    | Requires inbound reachability, another listener, and certificate address management.                   |
| RPC frames in execution polling       | Existing durable execution channel carries input and output                      | Couples terminal backpressure and disconnects to lifecycle reconciliation; polling adds input latency. |
| Separate outbound attachment channels | Worker polls for bounded tickets, then opens an mTLS HTTP upgrade per attachment | Works behind worker firewalls and keeps streaming traffic outside durable execution delivery.          |

Use separate outbound channels. The protected controller API authorizes a node,
instance, and attempt before publishing a short-lived ticket. An authenticated
worker session can claim only its own tickets. A ticket cannot select another
attempt or become a new execution command. Both ends check accepted ownership.

Exec creation and status include the caller's selected attempt. Losing a reply
can leave command creation uncertain; replay uses the same guest request ID and
attempt, and cannot execute on a replacement VM. Attaching never creates a
command. No command or stream is replayed by the transport.

Start with live logs, ordinary exec, and interactive exec. Keep the transport
usable for later copy and ingress without granting those capabilities yet.
Bound pending and active channels globally and per worker, expire pending
tickets, and cancel active channels on session replacement, revocation,
controller shutdown, and loss of the authorized attempt. Completed output keeps
its existing controller retention policy.
