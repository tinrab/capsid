mod conversion;
mod extent;
mod files;
mod folder;
mod staging;
mod sweep;

pub use capsid_host::{FETCHED, MANIFEST};
pub use extent::{EXTENT_BYTES, Part, advance, read_extent, read_extent_from};
pub use files::{inspect_artifact, open_file, read_manifest, verify_artifact};
pub use folder::{Manifest, Step, discard, fetch, present, receive, upload};
pub use staging::{Staging, StagingPurpose, pull, staging_path};
pub use sweep::{Retention, sweep_fetched, sweep_staging};

#[cfg(test)]
mod tests;
