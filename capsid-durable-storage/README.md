# capsid-durable-storage

[![Latest version](https://img.shields.io/crates/v/capsid-durable-storage.svg)](https://crates.io/crates/capsid-durable-storage)
[![Documentation](https://docs.rs/capsid-durable-storage/badge.svg)](https://docs.rs/capsid-durable-storage)
![License](https://img.shields.io/crates/l/capsid-durable-storage.svg)

Keeps the storage of Capsid durables on workers.
A script host, or the guest agent of a durable sandbox, runs each object's SQLite database in its guest and sends the pages of every commit to its worker, which writes them to its own copy of the file without opening it with SQLite.
Each shard is kept on up to three workers, and a commit is acknowledged once a majority of them hold it.
A shard of a script class takes commits and reads only from its owner, at the shard's current generation, while the owner's worker holds its lease from the controller; in a shard of an image class, each object is fenced by its key's generation instead.
