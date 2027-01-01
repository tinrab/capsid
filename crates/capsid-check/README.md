# capsid-check

[![Latest version](https://img.shields.io/crates/v/capsid-check.svg)](https://crates.io/crates/capsid-check)
[![Documentation](https://docs.rs/capsid-check/badge.svg)](https://docs.rs/capsid-check)
![License](https://img.shields.io/crates/l/capsid-check.svg)

`capsid check run` and `capsid check sim`: tests of a database that runs on Capsid, on a cluster or in the simulator.
Clients put, get, compare and set, delete, and add at every replica through a small HTTP contract, while faults hit the replicas and what the database stands on.
At the end they read every key from every replica, and `capsid-history` checks that some order of the operations explains every answer.
