# Worker failure and stateless capacity

Cluster services retain their original execution when their worker becomes
unreachable. Reconnecting reconciles that execution instead of replacing it.
To opt into stateless replacement, set `failover = "replace_unreachable"` in the
service declaration. The default is `failover = "retain"`.

With replacement enabled, services can regain capacity on another worker. Cell keeps the old execution records until
the worker proves removal. A disconnected agent is not evidence that its VMMs
have stopped.

```sh
cell cluster nodes --json
cell workload inspect SERVICE
cell workload inspect JOB
```

Worker inventory includes an optional `loss` assessment. It first reports
`suspected`, then `unavailable` after 30 seconds of continuous offline
observation. This grace follows the ordinary heartbeat freshness window, which
is normally ten seconds after abrupt agent loss. A clean disconnect starts the
grace immediately. A fresh online report closes the incident.

A controller restart or host boot restarts an unfinished suspicion period.
It does not declare every worker failed merely because reconnects have not
arrived yet. An already qualified incident and its replacement ownership remain
durable through controller restart.

## Replacement and cleanup

Opt-in replacement applies to a cluster service's current desired revision
when its running instance has no local volume mounts. Manually stopped or
retained execution is not restarted. An active rollout or unresolved template
change keeps its existing ownership and must converge before that replica is
replaced.

Cell retires the unavailable replica and admits a fresh replica under the
existing desired count. Multiple replicas can recover capacity without waiting
for an unreachable worker to return. Replacement uses the same revision and
ordinary placement constraints, resource admission, and stable publication.
Its private writable disk is fresh, as with ordinary service replacement.

The old replica remains inspectable in `retiring` state with its failure
incident. Traffic withdrawal, stop, and removal retain their original request
identities. Source-node resource reservations remain until removal proof.
When the worker reconnects, it receives the superseding intent and stops the old
execution. Old observations cannot make that replica the serving selection.

A service retains at most 64 owned replica incarnations, including pending
cleanup, with at most 16 desired replicas. Repeated failures stop admitting
replacements at that bound instead of forgetting old ownership. Inspection
explains when cleanup is holding further progress. Existing rollout rules can
also keep later template changes waiting for old cleanup.

## Data and uncertain outcomes

Volume-backed services remain on their storage node. Inspection reports the
placement blocker; Cell does not create an empty replacement volume elsewhere.
Explicit instances also remain assigned to their original worker.

An unfinished finite job becomes `unknown` after qualified worker loss. An
`on-failure` retry policy does not authorize rerunning an unknown outcome. The
job records the affected attempt and failure incident. A reconnect or stale
running observation cannot clear that uncertainty. Fresh terminal worker facts
can finish the original run; an explicit retry still requires the existing
uncertainty acknowledgement and termination fencing.

Controller schema 58 retains the explicit failover selection and prevents older
controllers from applying automatic replacement to a retained service. Workload
capability 9 includes this policy. Earlier controllers refuse upgraded state. This does not make
local storage replicated or establish exactly-once application effects.
