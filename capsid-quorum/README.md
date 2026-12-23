# capsid-quorum

[![Latest version](https://img.shields.io/crates/v/capsid-quorum.svg)](https://crates.io/crates/capsid-quorum)
[![Documentation](https://docs.rs/capsid-quorum/badge.svg)](https://docs.rs/capsid-quorum)
![License](https://img.shields.io/crates/l/capsid-quorum.svg)

What the two replicated stores of Capsid's workers share: `capsid-durable-storage`, which keeps the shards of durables, and `capsid-segment-log` with `capsid-ledger-storage`, which keep ledgers.
Both keep up to three replicas behind a generation that the controller assigns.
This crate has the rule by which a replica takes or refuses a generation, the majorities a claim needs, the requests to every replica at once, the report a worker repeats until the leader takes it, and the table of the stores a worker has open.
What is replicated, how a claim repairs the replicas, and who may write differ, and stay in those crates.
