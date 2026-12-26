mod conversion;
mod extent;
mod files;
mod folder;
mod staging;
mod sweep;

pub use capsid_host::{FETCHED, MANIFEST};
pub use extent::{EXTENT_BYTES, Extent, Part, read_extent, read_extent_from};
pub use files::{
    inspect_artifact, inspect_sealed, modified, open_file, read_manifest, set_modified,
};
pub use folder::{Contents, Manifest, Step, discard, fetch, present, receive, upload};
pub use staging::{Staging, StagingPurpose, staging_path};
pub use sweep::{Retention, sweep_fetched, sweep_staging};

#[cfg(test)]
mod tests;
