mod deadline;
pub mod diagnostic;
mod error;
mod files;
mod layout;
mod memory;
pub mod net;
pub mod output;
mod process;
pub mod secret;
mod shutdown;
pub mod systemd;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod task;
#[cfg(test)]
mod testing;

pub use deadline::{poll_until, poll_until_async, timed_out, with_deadline};
pub use error::{Categorized, Error, Result};
pub use files::{
    FileKind, IgnoreNotFound, NOBODY, atomic_json, atomic_write, chown_nobody, clone_file,
    fchown_nobody, file_kind, private_directory, read_json, read_json_optional, read_toml,
    rename_durable, require_regular_file, sorted_entries, sync_directory, sync_parent,
    try_lock_file,
};
pub use memory::{HostMemory, host_memory};
pub use layout::{AttemptDir, IMAGE_MANIFEST, ImageDir, PreparationDir, PublisherDir, StateLayout};
pub use process::{
    boot_id, boot_time, detach_supervisor_session, inspect_process, process_identity,
    process_is_live, terminate_process,
};
pub use shutdown::Shutdown;
pub use task::{ServiceTask, lock};

#[cfg(test)]
mod tests;
