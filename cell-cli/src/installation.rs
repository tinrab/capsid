//! Defaults belong to the installation containing the invoked executable.

use crate::context::DEFAULT_SOCKET;
use serde::Deserialize;
use std::{
    env,
    fs::File,
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[derive(Debug, Deserialize)]
pub(super) struct Service {
    pub user: bool,
    pub unit: String,
    pub state_dir: PathBuf,
    pub socket: PathBuf,
    pub diagnostic_unjailed: bool,
}

#[derive(Deserialize)]
struct Receipt {
    schema_version: u32,
    config: serde_json::Value,
}

#[derive(Debug)]
pub(super) struct Installation {
    pub prefix: PathBuf,
    pub release: PathBuf,
    pub service: Service,
}

pub(super) fn current() -> io::Result<Option<Installation>> {
    from_executable(&env::current_exe()?)
}

fn from_executable(executable: &Path) -> io::Result<Option<Installation>> {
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
            ));
        }
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.mode() & 0o022 != 0 || metadata.len() > 64 * 1024 {
        return Err(io::Error::other(
            "invalid installation receipt: expected a regular file of at most 64 KiB, not writable by other users",
        ));
    }
    let mut bytes = Vec::new();
    file.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 {
        return Err(io::Error::other("installation receipt exceeds 64 KiB"));
    }
    let receipt: Receipt = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    if receipt.schema_version != 1 {
        return Err(io::Error::other("unsupported installation receipt version"));
    }
    if receipt
        .config
        .get("role")
        .is_some_and(|role| role == "worker")
    {
        return Ok(None);
    }
    let service: Service = serde_json::from_value(receipt.config).map_err(io::Error::other)?;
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
        return Err(io::Error::other(
            "invalid paths or service name in installation receipt",
        ));
    }
    Ok(Some(Installation {
        prefix: prefix.to_owned(),
        release: release.to_owned(),
        service,
    }))
}

pub(super) fn local_socket() -> io::Result<PathBuf> {
    Ok(current()?
        .map(|i| i.service.socket)
        .unwrap_or_else(|| DEFAULT_SOCKET.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(root: &Path, config: serde_json::Value) -> io::Result<PathBuf> {
        let executable = root.join("releases").join("a".repeat(64)).join("bin/cell");
        std::fs::create_dir_all(
            executable
                .parent()
                .ok_or_else(|| io::Error::other("missing test bin"))?,
        )?;
        std::fs::write(
            root.join("installation.json"),
            serde_json::to_vec(&serde_json::json!({"schema_version":1,"config":config}))?,
        )?;
        Ok(executable)
    }

    #[test]
    fn installed_executable_uses_its_own_service_settings() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let executable = receipt(
            root.path(),
            serde_json::json!({"user":true,"unit":"custom.service","state_dir":"/tmp/state","socket":"/tmp/state/api.sock","diagnostic_unjailed":true,"runtime":false}),
        )?;
        let installation = from_executable(&executable)?
            .ok_or_else(|| io::Error::other("installation missing"))?;
        assert_eq!(
            installation.service.socket,
            Path::new("/tmp/state/api.sock")
        );
        assert_eq!(installation.service.unit, "custom.service");
        assert!(installation.service.user);
        Ok(())
    }

    #[test]
    fn malformed_receipt_never_falls_back_to_a_different_daemon() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let executable = receipt(
            root.path(),
            serde_json::json!({"user":true,"socket":"relative"}),
        )?;
        assert!(from_executable(&executable).is_err());
        Ok(())
    }

    #[test]
    fn worker_installation_does_not_select_a_controller_socket() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let executable = receipt(root.path(), serde_json::json!({"role":"worker"}))?;
        assert!(from_executable(&executable)?.is_none());
        Ok(())
    }
}
