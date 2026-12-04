use std::{
    fs::File,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
};

use capsid_protocol::read_bounded;
use serde::de::DeserializeOwned;

use crate::error::{Error, Result};

const MAX_CREDENTIAL_FILE_BYTES: u64 = 64 * 1024;

pub fn private_read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let fd = rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )?;
    let file = File::from(fd);
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != rustix::process::geteuid().as_raw()
        || metadata.permissions().mode() & 0o077 != 0
        || metadata.len() > MAX_CREDENTIAL_FILE_BYTES
    {
        return Err(Error::denied(
            "credential must be an owned private bounded regular file",
        ));
    }

    let bytes = read_bounded(file, MAX_CREDENTIAL_FILE_BYTES)?;
    serde_json::from_slice(&bytes).map_err(Error::Credential)
}
