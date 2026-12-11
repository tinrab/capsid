# capsid-durable-sqlite

[![Latest version](https://img.shields.io/crates/v/capsid-durable-sqlite.svg)](https://crates.io/crates/capsid-durable-sqlite)
[![Documentation](https://docs.rs/capsid-durable-sqlite/badge.svg)](https://docs.rs/capsid-durable-sqlite)
![License](https://img.shields.io/crates/l/capsid-durable-sqlite.svg)

The SQLite database of one Capsid durable, as a guest program runs it: `capsid-isolate` for a script durable, and the guest agent for a sandbox durable.
The database is in write-ahead log mode with automatic checkpoints off, so the pages of each commit can be read from the log and sent to the worker.
An authorizer hides the runtime's own `_capsid_` tables from user SQL, and limits cap the database at the class's `storage_mib`.
