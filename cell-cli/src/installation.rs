use std::{
    env,
    fs::File,
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use cell::error::{Error, Result};
use cell_protocol::read_bounded;
use serde::Deserialize;

use crate::context::DEFAULT_SOCKET;

const RECEIPT_VERSION: u32 = 1;

const MAX_RECEIPT_BYTES: u64 = 64 * 1024;

#[derive(Debug, Deserialize)]
pub(crate) struct Service {
    pub(crate) user: bool,
    pub(crate) unit: String,
    pub(crate) state_dir: PathBuf,
    pub(crate) socket: PathBuf,
    pub(crate) diagnostic_unjailed: bool,
}

#[derive(Deserialize)]
struct Receipt {
    schema_version: u32,
    config: serde_json::Value,
}

#[derive(Debug)]
pub(crate) struct Installation {
    pub(crate) prefix: PathBuf,
    pub(crate) release: PathBuf,
    pub(crate) service: Service,
}

impl Installation {
    pub(crate) fn guest_assets(&self) -> PathBuf {
        self.release.join("share/cell/guests/builder.json")
    }
}

pub(crate) fn current() -> Result<Option<Installation>> {
    from_executable(&env::current_exe()?)
}

fn from_executable(executable: &Path) -> Result<Option<Installation>> {
    let Some(bin) = executable
        .parent()
        .filter(|p| p.file_name().is_some_and(|s| s == "bin"))
    else {
        return Ok(None);
    };
    let Some(release) = bin.parent() else {
        return Ok(None);
    };
    let Some(releases) = release
        .parent()
        .filter(|p| p.file_name().is_some_and(|s| s == "releases"))
    else {
        return Ok(None);
    };
    let Some(prefix) = releases.parent() else {
        return Ok(None);
    };
    let Some(identity) = release.file_name().and_then(|s| s.to_str()) else {
        return Ok(None);
    };
    if identity.len() != 64
        || !identity
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Ok(None);
    }

    let path = prefix.join("installation.json");
    let file = match File::options()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(&path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        // Unprivileged clients of a system installation retain the standard
        // system socket. The root-owned receipt is deliberately private.
        Err(error)
            if error.kind() == io::ErrorKind::PermissionDenied
                && path.symlink_metadata()?.uid() == 0 =>
        {
            return Ok(None);
        }
        Err(error) => {
            return Err(io::Error::new(
                error.kind(),
                format!(
                    "read {}: {error}; use --socket to select an explicit endpoint",
                    path.display()
                ),
            )
            .into());
        }
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.mode() & 0o022 != 0 || metadata.len() > MAX_RECEIPT_BYTES {
        return Err(Error::invalid(
            "invalid installation receipt: expected a regular file of at most 64 KiB, not writable by other users",
        ));
    }

    let bytes = read_bounded(file, MAX_RECEIPT_BYTES)?;
    let receipt: Receipt = serde_json::from_slice(&bytes).map_err(invalid_receipt)?;
    if receipt.schema_version != RECEIPT_VERSION {
        return Err(Error::unsupported(
            "unsupported installation receipt version",
        ));
    }

    if receipt
        .config
        .get("role")
        .is_some_and(|role| role == "worker")
    {
        return Ok(None);
    }

    let service: Service = serde_json::from_value(receipt.config).map_err(invalid_receipt)?;
    if !service.socket.is_absolute()
        || !service.state_dir.is_absolute()
        || service.unit.len() > 109
        || !service.unit.ends_with(".service")
        || !service
            .unit
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !service
            .unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(Error::invalid(
            "invalid paths or service name in installation receipt",
        ));
    }
    Ok(Some(Installation {
        prefix: prefix.to_owned(),
        release: release.to_owned(),
        service,
    }))
}

fn invalid_receipt(error: serde_json::Error) -> Error {
    Error::invalid("invalid installation receipt").with_source(error)
}

pub(crate) fn local_socket() -> Result<PathBuf> {
    Ok(current()?.map_or_else(|| DEFAULT_SOCKET.into(), |i| i.service.socket))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(root: &Path, config: serde_json::Value) -> Result<PathBuf> {
        let executable = root.join("releases").join("a".repeat(64)).join("bin/cell");
        std::fs::create_dir_all(
            executable
                .parent()
                .ok_or_else(|| Error::internal("missing test bin"))?,
        )?;
        std::fs::write(
            root.join("installation.json"),
            serde_json::to_vec(&serde_json::json!({"schema_version":1,"config":config}))?,
        )?;
        Ok(executable)
    }

    #[test]
    fn test_installed_executable_uses_its_own_service_settings() -> Result<()> {
        let root = tempfile::tempdir()?;
        let executable = receipt(
            root.path(),
            serde_json::json!({"user":true,"unit":"custom.service","state_dir":"/tmp/state","socket":"/tmp/state/api.sock","diagnostic_unjailed":true,"runtime":false}),
        )?;
        let installation =
            from_executable(&executable)?.ok_or_else(|| Error::internal("installation missing"))?;
        assert_eq!(
            installation.service.socket,
            Path::new("/tmp/state/api.sock")
        );
        assert_eq!(installation.service.unit, "custom.service");
        assert!(installation.service.user);
        Ok(())
    }

    #[test]
    fn test_malformed_receipt_never_falls_back_to_a_different_daemon() -> Result<()> {
        let root = tempfile::tempdir()?;
        let executable = receipt(
            root.path(),
            serde_json::json!({"user":true,"socket":"relative"}),
        )?;
        assert!(from_executable(&executable).is_err());
        Ok(())
    }

    #[test]
    fn test_worker_installation_does_not_select_a_controller_socket() -> Result<()> {
        let root = tempfile::tempdir()?;
        let executable = receipt(root.path(), serde_json::json!({"role":"worker"}))?;
        assert!(from_executable(&executable)?.is_none());
        Ok(())
    }
}
