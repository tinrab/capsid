//! Fixed remote helper sessions carried by the operator's OpenSSH client.

use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    process::{Child, ChildStdin, ChildStdout, Command},
};

pub mod framing;

/// SSH context input. Validate after reading persisted configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    /// OpenSSH URI, including optional user and port.
    pub destination: String,
    /// Socket on the selected server, accessed with the SSH login's permissions.
    pub socket: PathBuf,
    /// Installed remote executable, either `cell` or an absolute path.
    pub remote_cell: String,
    /// Optional invoking-machine OpenSSH configuration file.
    pub config: Option<PathBuf>,
}

impl Endpoint {
    /// Reject ambiguous URLs, embedded credentials, and malformed helper paths.
    pub fn validate(&self) -> io::Result<()> {
        let url = url::Url::parse(&self.destination).map_err(io::Error::other)?;
        if url.scheme() != "ssh"
            || url.host_str().is_none()
            || url.password().is_some()
            || url.port() == Some(0)
            || !matches!(url.path(), "" | "/")
            || url.query().is_some()
            || url.fragment().is_some()
            || !url
                .username()
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
            || self
                .destination
                .bytes()
                .any(|c| c.is_ascii_control() || c.is_ascii_whitespace())
        {
            return Err(io::Error::other(
                "SSH endpoint must be ssh://[user@]host[:port], without password, path, query, or fragment",
            ));
        }
        if let Some(url::Host::Domain(host)) = url.host()
            && (host.starts_with('-')
                || !host
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c)))
        {
            return Err(io::Error::other("invalid SSH host or host alias"));
        }
        let socket = self
            .socket
            .to_str()
            .ok_or_else(|| io::Error::other("remote socket must be UTF-8"))?;
        if !self.socket.is_absolute()
            || socket.len() > 100
            || socket.bytes().any(|c| c.is_ascii_control())
        {
            return Err(io::Error::other(
                "remote socket must be an absolute path of at most 100 bytes without control characters",
            ));
        }
        if (self.remote_cell != "cell" && !Path::new(&self.remote_cell).is_absolute())
            || self.remote_cell.len() > 4096
            || self.remote_cell.bytes().any(|c| c.is_ascii_control())
        {
            return Err(io::Error::other(
                "remote cell executable must be 'cell' or an absolute path without control characters",
            ));
        }
        Ok(())
    }

    /// A fixed helper invocation. No workload values become remote shell arguments.
    fn helper(&self) -> String {
        format!(
            "exec {} --socket {} transport --protocol {}",
            quote(&self.remote_cell),
            quote(&self.socket.to_string_lossy()),
            crate::api::VERSION
        )
    }
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(super) struct Transport {
    endpoint: Endpoint,
    // A private per-CLI control path prevents another context sharing its connection.
    directory: tempfile::TempDir,
}

impl Transport {
    pub(super) fn create(endpoint: Endpoint) -> io::Result<Self> {
        endpoint.validate()?;
        let directory = tempfile::Builder::new().prefix("cell-ssh-").tempdir()?;
        Ok(Self {
            endpoint,
            directory,
        })
    }

    pub(super) fn connect(&self) -> io::Result<Stream> {
        let mut command = Command::new("ssh");
        if let Some(config) = &self.endpoint.config {
            command.arg("-F").arg(config);
        }
        command
            .args([
                "-T",
                "-a",
                "-x",
                "-o",
                "ClearAllForwardings=yes",
                "-o",
                "RemoteCommand=none",
                "-o",
                "ForkAfterAuthentication=no",
                "-o",
                "ControlMaster=auto",
                "-o",
                "ControlPersist=5",
                "-o",
                "ConnectTimeout=10",
                "-o",
                "ConnectionAttempts=1",
                "-o",
                "ServerAliveInterval=15",
                "-o",
                "ServerAliveCountMax=2",
            ])
            .arg("-S")
            .arg(self.directory.path().join("control"))
            .arg("--")
            .arg(&self.endpoint.destination)
            .arg(self.endpoint.helper())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let mut child = command.spawn()?;
        let input = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("SSH stdin unavailable"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("SSH stdout unavailable"))?;
        Ok(Stream {
            inner: framing::Framed::new(output, input),
            _child: child,
        })
    }
}

pub(super) struct Stream {
    inner: framing::Framed<ChildStdout, ChildStdin>,
    _child: Child,
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn endpoint(destination: &str) -> Endpoint {
        Endpoint {
            destination: destination.into(),
            socket: "/run/cell/api.sock".into(),
            remote_cell: "cell".into(),
            config: None,
        }
    }
    #[test]
    fn only_unambiguous_ssh_destinations_are_accepted() {
        for value in [
            "ssh://alice@node:2222",
            "ssh://dev_alias",
            "ssh://[::1]:2222",
        ] {
            assert!(endpoint(value).validate().is_ok(), "{value}");
        }
        for value in [
            "http://node",
            "ssh://u:p@node",
            "ssh://node/path",
            "ssh://node?x=y",
            "ssh://node#x",
            "ssh://node:0",
            "ssh://-proxy",
            "ssh://u%40x@node",
            "ssh://node\n",
        ] {
            assert!(endpoint(value).validate().is_err(), "{value}");
        }
    }
    #[test]
    fn helper_arguments_cannot_become_shell_commands() {
        let mut value = endpoint("ssh://node");
        value.socket = "/tmp/a'; touch /tmp/injected; echo '".into();
        assert!(value.validate().is_ok());
        assert_eq!(
            value.helper(),
            "exec 'cell' --socket '/tmp/a'\\''; touch /tmp/injected; echo '\\''' transport --protocol 1"
        );
    }
}
