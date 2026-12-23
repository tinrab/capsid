// Written from the protocols in Nix's manual (`doc/manual/source/protocols/`):
// nix32, store paths, `.narinfo`, and the Nix archive. No code comes from Nix.

mod conversion;
mod error;
mod hash;
mod nar;
mod narinfo;
mod nix32;
mod store_path;

pub use error::{Error, Result};
pub use hash::{format_sha256, parse_sha256};
pub use nar::{Sink, TarSink, decompress, read as read_nar, write_store_directories};
pub use narinfo::{NarInfo, PublicKey};
pub use store_path::{STORE, StorePath};
