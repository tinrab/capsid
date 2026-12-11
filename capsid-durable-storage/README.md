# capsid-durable-storage

[![Latest version](https://img.shields.io/crates/v/capsid-durable-storage.svg)](https://crates.io/crates/capsid-durable-storage)
[![Documentation](https://docs.rs/capsid-durable-storage/badge.svg)](https://docs.rs/capsid-durable-storage)
![License](https://img.shields.io/crates/l/capsid-durable-storage.svg)

Keeps the storage of Capsid script durables on a worker.
A script host runs each object's SQLite database in its guest and sends the pages of every commit to its worker, which writes them to its own copy of the file without opening it with SQLite.
The worker accepts commits and reads only from a shard's owner, at the shard's current generation, while its lease from the controller holds.
