# Node inspection

`cell node inspect` prints the persistent identity and current host capacity of
the worker behind the selected daemon endpoint. It uses the same target rules
as instance commands:

```sh
cell node inspect
cell --context vps node inspect
cell --socket /path/to/api.sock node inspect
```

The response is JSON. `id` identifies the node's retained worker journal.
`boot_id` identifies the current Linux kernel boot. Controller restarts, a
controller-only rebuild, and repeated inspection retain `id`. A fresh worker
journal receives a different ID, including on the same host and kernel.

`architecture`, `operating_system`, and `runtime` describe the configured worker.
`diagnostic_unjailed` explicitly identifies the diagnostic execution mode.
Inspection does not launch a guest or replace `cell doctor` and real-boot
qualification.

`capacity` reports logical CPUs available to the worker process, total and
currently available host memory in MiB, and total and available storage bytes on
the state filesystem. Measurements can change immediately. They do not subtract
every outstanding resource promise or grant a scheduling reservation. Existing
local admission remains responsible for accepting work.

Node identity is independent of SSH host names, saved context names, socket
paths, controller request IDs, and kernel boot IDs. Changing a context's name
does not change the node. An unreachable selected endpoint fails without
inspecting a different local node.

Worker schema 11 adds the identity transactionally, preserving existing
execution and the schema-10 authority binding. A modern journal with a missing
or malformed identity blocks startup before controller initialization. Startup
does not silently generate a replacement identity for damaged modern state.

Whole-node backup and restore retain the worker journal and therefore the node
ID. A copied journal represents the same node lineage. Starting two independent
workers from that copy is not enrollment or a supported cloning procedure.
Keep the source fenced under the [restore contract](backup.md).

Node inspection is the first cluster increment. Worker credentials now have a
separate [enrollment workflow](cluster.md). See [worker execution](workers.md) and
[workload placement](placement.md) for remote workloads and resource reservations.
Draining and further cluster work remain in [the pilot checklist](../plan.md#open-qualification-checklist).
