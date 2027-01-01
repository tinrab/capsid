# capsid-ledger-storage

Ledgers on Capsid workers.
A ledger's entries live in a segment log (`capsid-segment-log`) on up to three workers; the first of them sequences it.

`Ledgers` is a worker's handle on the ledgers it keeps or sequences.
It follows the worker's routes, starts a sequencer when a route names this worker at a new generation, serves the segment log's requests from other workers' sequencers, and answers calls to the ledgers it sequences:

- appends, claims, and releases, each an entry or a batch of entries in the log, checked against the claim's epoch and holder;
- the end of a shard that was split, after which its successors take entries;
- reads of committed entries, which wait for new ones;
- `tail`, confirmed at a majority of the replicas when it must be linearizable;
- snapshots, written in parts and sent to every replica, and trims up to the latest one.

A retry of a write with the same request ID within 60 s gets the first answer.
A new sequencer reads the claim and the recent writes back from the end of the log.
