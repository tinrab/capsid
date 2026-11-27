use std::{
    env,
    fs::File,
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use cell::error::{Error, Result};
use cell_protocol::{ContentDigest, read_bounded};
use serde::Deserialize;

use crate::context::DEFAULT_SOCKET;

const RECEIPT_VERSION: u32 = 1;

const MAX_RECEIPT_BYTES: u64 = 64 * 1024;

const MAX_UNIT_BYTES: usize = 109;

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
    config: Config,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum WorkerRole {
    Worker,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Config {
    Worker {
        #[serde(rename = "role")]
        _role: WorkerRole,
    },

    Controller(Service),
}

impl Service {
    fn validate(&self) -> Result<()> {
        let unit = self.unit.as_bytes();
        if !self.socket.is_absolute()
            || !self.state_dir.is_absolute()
            || unit.len() > MAX_UNIT_BYTES
            || !self.unit.ends_with(".service")
            || !unit.first().is_some_and(u8::is_ascii_alphanumeric)
            || !unit
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(b))
        {
            return Err(Error::invalid(
                "invalid paths or service name in installation receipt",
            ));
        }
        Ok(())
    }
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
    let Some((prefix, release)) = release_layout(executable) else {
        return Ok(None);
    };
    let Some(file) = open_receipt(&prefix.join("installation.json"))? else {
        return Ok(None);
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

    let service = match receipt.config {
        Config::Worker { .. } => return Ok(None),
        Config::Controller(service) => service,
    };
    service.validate()?;
    Ok(Some(Installation {
        prefix: prefix.to_owned(),
        release: release.to_owned(),
        service,
    }))
}

// An installed executable lives at `<prefix>/releases/<sha256>/bin/cell`.
fn release_layout(executable: &Path) -> Option<(&Path, &Path)> {
    let bin = executable
        .parent()
        .filter(|p| p.file_name().is_some_and(|s| s == "bin"))?;
    let release = bin.parent()?;
    let releases = release
        .parent()
        .filter(|p| p.file_name().is_some_and(|s| s == "releases"))?;
    let prefix = releases.parent()?;
    let identity = release.file_name()?.to_str()?;
    ContentDigest::from_hex(identity).ok()?;
    Some((prefix, release))
}

fn open_receipt(path: &Path) -> Result<Option<File>> {
    match File::options()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)
    {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        // Unprivileged clients of a system installation retain the standard
        // system socket. The root-owned receipt is deliberately private.
        Err(error)
            if error.kind() == io::ErrorKind::PermissionDenied
                && path.symlink_metadata()?.uid() == 0 =>
        {
            Ok(None)
        }
        Err(error) => Err(Error::from(error).context(format!(
            "read {}; use --socket to select an explicit endpoint",
            path.display()
        ))),
    }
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
    use crate::testing::Result;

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
    fn test_installed_executable_uses_its_own_service_settings() -> Result {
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
    fn test_malformed_receipt_never_falls_back_to_a_different_daemon() -> Result {
        let root = tempfile::tempdir()?;
        let executable = receipt(
            root.path(),
            serde_json::json!({"user":true,"socket":"relative"}),
        )?;
        assert!(from_executable(&executable).is_err());
        Ok(())
    }

    #[test]
    fn test_worker_installation_does_not_select_a_controller_socket() -> Result {
        let root = tempfile::tempdir()?;
        let executable = receipt(root.path(), serde_json::json!({"role":"worker"}))?;
        assert!(from_executable(&executable)?.is_none());
        Ok(())
    }
}
