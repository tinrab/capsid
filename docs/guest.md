# The guest socket

A program in a sandbox talks to Cell through a local socket,
`/run/cell/cell.sock` (also `127.0.0.1:7377` inside the guest). The Cell process
running the VM attaches the sandbox's identity to every call, so a guest needs
no credentials and cannot act as another sandbox. Calls that change state are
decided where controller state lives: the local daemon, or the leading
controller for a sandbox on an enrolled worker.

`examples/ledgers/cell.py` is a single-file Python client for every route.
Mutations take an `x-cell-request-id` header; retrying with the same ID never
applies the change twice. Errors are JSON `{ "code", "error" }` with codes such
as `conflict`, `permission_denied`, `not_found`, and `quota_exceeded`.

## Identity and brokers

| Route             | Purpose                                                                                             |
| ----------------- | --------------------------------------------------------------------------------------------------- |
| `GET /v1/self`    | Instance, attempt, workload, replica, resources, egress, ledgers, and children budget               |
| `GET /v1/brokers` | Broker routes of the sandbox's egress policy: name, URL, methods, paths, usage, remaining allowance |

See [brokered egress](networking.md#brokered-egress).

## Ledgers

| Route                                                   | Purpose                                                      |
| ------------------------------------------------------- | ------------------------------------------------------------ |
| `GET /v1/ledgers`                                       | The sandbox's ledger bindings                                |
| `POST /v1/ledgers/{name}/entries`                       | Append one JSON value (`expect_next` for compare-and-append) |
| `GET /v1/ledgers/{name}/entries?from&limit&wait_millis` | Read a page; with `wait_millis`, wait for an append          |
| `POST /v1/ledgers/{name}/snapshot?index`                | Store state covering entries up to `index` and delete them   |
| `POST /v1/ledgers/{name}/lease?ttl_millis`              | Acquire or renew the exclusive writer lease                  |

A waiting read costs nothing while it waits: it is woken by an append, at most
every five seconds per decision.

## Children

A sandbox with a `children` budget starts workloads as its children. Children
fit within the budget, bind only the parent's ledgers with no more access, use
no egress policy or the parent's own, and end when the parent ends. A child may
have its own smaller budget, up to four levels deep.

| Route                                                                    | Purpose                                                                              |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------ |
| `POST /v1/children`                                                      | Start a child from a workload definition                                             |
| `GET /v1/children`                                                       | Inspections of the sandbox's children                                                |
| `GET /v1/children/{name}?wait_millis`                                    | One child's inspection; for a job, wait for its result                               |
| `DELETE /v1/children/{name}`                                             | Remove a child and its instances                                                     |
| `GET /v1/children/{name}/logs?replica&attempt&serial&offset&wait_millis` | A replica's output, live or retained; with `wait_millis`, follow it                  |
| `POST /v1/children/{name}/exec?wait_millis`                              | Run `{ argv, replica }` in a running replica; returns state, outcome, stdout, stderr |
| `GET /v1/children/{name}/exec/{request}?replica&attempt&wait_millis`     | Status of a command started earlier                                                  |

Logs and commands reach a child on an enrolled worker through the same worker
attachments as `cell logs` and `cell exec`. A command runs once per request ID
and is pinned to the replica's attempt: after a restart, a query is refused
rather than rerun. Commands take no stdin.

Children may use a restart policy. On an enrolled worker, a child restarts on
the same worker once it reports the previous VM ended; see
[automatic restart](restart.md).
