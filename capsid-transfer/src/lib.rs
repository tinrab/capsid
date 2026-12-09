mod extent;
mod files;
mod staging;
mod sweep;
mod upload;

pub use extent::{EXTENT_BYTES, Part, advance, read_extent};
pub use files::{MANIFEST, inspect_artifact, open_file, read_manifest, verify_artifact};
pub use staging::{Staging, StagingPurpose, pull, staging_path};
pub use sweep::{FETCHED, Retention, SWEEP_GRACE, sweep_fetched, sweep_staging};
pub use upload::{Step, receive_upload, send_upload};

#[cfg(test)]
mod tests;
