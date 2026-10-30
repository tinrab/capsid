# Local replica ownership

The workload record now stores a uniform list of replicas, each owning its
launch and revision rollout. The CLI and controller now accept bounded desired
counts and reconcile scale-up, withdrawal, drain, and removal. Publisher route
sets and capability checks are implemented. Existing instance restart, disk
fencing, image preparation, readiness, and attempt history remain the execution
mechanisms. Bounded local scaling has completed its acceptance checks. See
[scaling acceptance](../verification/scaling-qualification.md).

## Shapes considered

| Shape                                 | Concrete representation                                   | Consequence                                                                                                                                      |
| ------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| Additional instances beside a primary | Existing `Workload` plus `extra_instances`                | Replica zero owns different lifecycle and update rules. Scale-to-zero and primary loss require special cases.                                    |
| Nested declarations                   | One internal `Workload` per replica                       | Reuses reconciliation but invents workload identities and namespaces for replicas. Parent removal and revisions acquire another ownership layer. |
| Uniform replica records               | Declaration plus independently identified replica records | Every replica has the same launch, rollout, stop, drain, and removal rules. The declaration owns desired configuration and publication.          |

Use uniform replica records. An instance is one retained execution environment;
a VM attempt is one boot of that environment. A replica is a service-owned
place for a sequence of revision launches. These identities must remain distinct.

```text
Workload
  id, name, desired revision, desired count, lifecycle
  Replica[]
    id, ordinal, current selection, lifecycle, optional rollout
      Instance
        pinned image, private disk, process configuration
        Attempt[]
  Publisher
    immutable listener bindings
    generation -> ready (revision, replica, instance, attempt) targets
    active connections per attempt
```

## Reconciliation requirements

Persist the declaration, desired count, replica identities, and launch request
identities before starting acquisition or creating VMs. Equivalent deployment
and a replayed scale request must not create extra replicas. A removed replica
incarnation is never reused by an older request. Deleting a declaration cancels
all pending launches in the acceptance transaction and fences subsequent starts.

New replicas use the revision's pinned image selection. Scaling a running
revision does not resolve a moved registry tag. A declaration with zero replicas
still needs a durable image-acquisition identity before later launch.

Schema 18 gives every revision an acquisition record when the definition is
accepted. The record starts deferred and advances through queued, acquiring,
and ready or failed states. A ready record contains the immutable OCI manifest
and resolved template. Replica launch requests consume that template with a
fresh instance name. They do not own the acquisition or reread an alias.
Cancelling a launch leaves revision acquisition intact. Declaration removal
fences creation and releases source cache roots after resource cleanup.

Keep desired count separate from the application template revision. A count
change must not replace healthy instances whose template did not change.
A fresh `deploy` makes the file's count authoritative; replaying an older deploy
or scale receipt only returns that operation's selection. It must not restore
an old count. Explicit rollback replaces the application template through fresh
launch identities while retaining the current desired count. Initial zero can
defer acquisition, but an image already pinned by a revision stays pinned across
scale-to-zero and subsequent scale-up.

Keep desired-configuration generations separate from template-rollout
generations. A count-only operation changes the desired generation without
restarting healthy replicas or retrying a failed template rollout. Each replica
records the template generation it serves. Explicit rollback advances that
generation even when it selects the same revision, so it still launches fresh
instances. Deployment and scale receipts retain their accepted revision, count,
and generation; replay returns that selection without changing current intent.

Manual stop remains an explicit suspension of that retained replica. Reconcile
must not evade it by allocating an anonymous replacement. Restart policy
continues to decide retries of known and unknown outcomes. Finite jobs remain
single-instance runs with their existing separate retry budget.
Controller-owned scale-down must suspend instance restart policy in the same
transaction as its stop intent, as revision retirement already does. Otherwise
`unless-stopped` could restart an instance while its replica is being removed.

Use one candidate at a time across the service for revision replacement. Keep
healthy old replicas serving until each candidate passes readiness. A failed
candidate preserves healthy serving capacity and exposes its failure. Desired
count changes during rollout must converge without retiring the last required
healthy replica or reviving a removed incarnation. Rollback selects an explicit
pinned revision and uses the same replacement rules.

Scale-down removes a target from new routing, waits for a route-generation
acknowledgement that fences captured handshakes, drains existing connections
within the configured deadline, then stops and removes the instance. Removal
requires actual VM and management-guest termination. Scale-to-zero retains
listener ownership and reusable revision/image identity.

A service with an exclusive named volume cannot have more than one replica,
including read-only attachments under the current volume contract. Reject that
request before acquisition or side effects. Stateful replacement continues to
require stop-before-start and the existing disk lease proof.

## Routing foundation

A listener owns a ready target set rather than one endpoint. Each TCP connection
selects a target once, in round-robin order for that binding. It remains on that
attempt through drain. Readiness changes affect new selection. Backend failure
does not replay a connection or application bytes on a second target.

Hold the routing read lock while capturing an endpoint and incrementing its
attempt connection count. A route writer takes the write lock before publishing
its acknowledgement. This preserves the existing guarantee that draining sees
handshakes captured just before a route change.

Older publishers must not receive a multi-target route they cannot interpret.
Schema 19 guards route-set publisher files. The controller retains version-1
single-target routes for live older publishers and writes version-2 sets after
the publisher advertises support. Acknowledgement checks the complete desired
set and generation before retirement. Replica reconciliation applies the count
and lifecycle rules above.
Migration must preserve a legacy live VM, its pinned launch, manual stop intent,
listener ownership, and outstanding mutation receipts. Public inspection should
show all replica identities and readiness rather than treating one as primary.

## Verification sequence

1. Exercise target-set selection and fencing through real listener sockets,
   including a stream spanning target withdrawal, half-close, and per-attempt
   accounting. These are router tests, not a claim that service scaling works.
2. Verify declaration and replica transactions, migration, request replay,
   cancellation, capacity waits, and exclusive-volume rejection.
3. Drive actual CLI deployment, scale-up, scale-down, zero, readiness loss,
   rolling update, rollback, and removal through KVM. Inject controller loss at
   each durable boundary and recheck actual process and disk ownership.
4. Rerun existing single-service, job, volume, restart, update, and remote suites.

The desired-replica task is complete with CLI and controller acceptance through
16 actual VMs. [Complete local orchestration](../verification/local-orchestration.md)
has also passed diagnostic acceptance. Later cluster qualification remains open.
