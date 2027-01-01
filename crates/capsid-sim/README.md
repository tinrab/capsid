# capsid-sim

[![Latest version](https://img.shields.io/crates/v/capsid-sim.svg)](https://crates.io/crates/capsid-sim)
[![Documentation](https://docs.rs/capsid-sim/badge.svg)](https://docs.rs/capsid-sim)
![License](https://img.shields.io/crates/l/capsid-sim.svg)

`capsid sim`: a Capsid cluster in one process, for the tests of programs that use the guest API.
The controller is the daemon's own, with its store and its API.
Each worker has a journal, the replicas and sequencers of ledgers, and a guest gateway, which are the code that real workers run.
Only the machines are missing: a sandbox is a Unix socket that answers the guest API, or a process of this machine that finds it at the address it has in a sandbox, and messages between workers don't leave the process.
