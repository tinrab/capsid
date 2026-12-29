# capsid-core

Macros, errors, and small utilities that every Capsid crate shares, the guest programs included.
It depends only on std, serde, uuid, base64, rustix, and zeroize, with rusqlite behind the `sql` feature, so it builds for the musl guests.
