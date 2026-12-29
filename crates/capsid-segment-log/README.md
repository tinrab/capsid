# capsid-segment-log

[![Latest version](https://img.shields.io/crates/v/capsid-segment-log.svg)](https://crates.io/crates/capsid-segment-log)
[![Documentation](https://docs.rs/capsid-segment-log/badge.svg)](https://docs.rs/capsid-segment-log)
![License](https://img.shields.io/crates/l/capsid-segment-log.svg)

Replicated logs on Capsid workers, which ledgers are built on.
A log's entries are numbered from 1 with no gaps and kept on up to three workers.
The controller gives each log a generation, a sequencer, and replicas, and raises the generation on every change.
The sequencer of a generation claims it at a majority of the replicas and of the replicas before the change, adopts the log with the greatest log generation and last index, aligns a majority to it, and then takes appends, each acknowledged once a majority of the replicas has fsynced it.
Each replica keeps its entries in append-only chunk files of checksummed records, with the latest snapshot an application stored.
