use std::{
    io,
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    task::{Context, Poll},
};

use capsid_core::is_default;
use capsid_host::net::Framed;
use capsid_model::api;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    process::{Child, ChildStdin, ChildStdout, Command},
};

use crate::{Error, Result};

// A Unix socket's address holds little more.
const MAX_SOCKET_BYTES: usize = 100;

const MAX_EXECUTABLE_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub destination: String,

    pub socket: PathBuf,

    pub remote_capsid: String,

    pub config: Option<PathBuf>,

    // The login isn't root, and `sudo` without a password makes it so.
    #[serde(default, skip_serializing_if = "is_default")]
    pub sudo: bool,
}

impl Endpoint {
    pub fn validate(&self) -> Result<()> {
        let url = url::Url::parse(&self.destination)
            .map_err(|error| Error::invalid("invalid SSH endpoint URL").with_source(error))?;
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
            return Err(Error::invalid(
                "SSH endpoint must be ssh://[user@]host[:port], without password, path, query, or fragment",
            ));
        }

        if let Some(url::Host::Domain(host)) = url.host()
            && (host.starts_with('-')
                || !host
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c)))
        {
            return Err(Error::invalid("invalid SSH host or host alias"));
        }

        let socket = self
            .socket
            .to_str()
            .ok_or_else(|| Error::invalid("remote socket must be UTF-8"))?;
        if !self.socket.is_absolute()
            || socket.len() > MAX_SOCKET_BYTES
            || socket.bytes().any(|c| c.is_ascii_control())
        {
            return Err(Error::invalid(format!(
                "remote socket must be an absolute path of at most {MAX_SOCKET_BYTES} bytes without control characters"
            )));
        }

        if (self.remote_capsid != "capsid" && !Path::new(&self.remote_capsid).is_absolute())
            || self.remote_capsid.len() > MAX_EXECUTABLE_BYTES
            || self.remote_capsid.bytes().any(|c| c.is_ascii_control())
        {
            return Err(Error::invalid(format!(
                "remote capsid executable must be 'capsid' or an absolute path of at most {MAX_EXECUTABLE_BYTES} bytes without control characters"
            )));
        }
        Ok(())
    }

    // An `ssh` to the destination that shares the connection at `control`; the
    // remote command is still to be added.
    pub fn ssh(&self, control: &Path, options: &[&str]) -> Command {
        let mut command = Command::new("ssh");
        if let Some(config) = &self.config {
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
            .args(options)
            .arg("-S")
            .arg(control)
            .arg("--")
            .arg(&self.destination)
            .kill_on_drop(true);
        command
    }

    fn helper(&self) -> String {
        format!(
            "exec {}{} --socket {} transport --protocol {}",
            if self.sudo { "sudo -n -- " } else { "" },
            quote(&self.remote_capsid),
            quote(&self.socket.to_string_lossy()),
            api::VERSION
        )
    }
}

// One word of a command for the far side's shell.
pub fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(crate) struct Transport {
    endpoint: Endpoint,

    // A private per-CLI control path prevents another context sharing its connection.
    directory: tempfile::TempDir,
}

impl Transport {
    pub(crate) fn create(endpoint: Endpoint) -> Result<Self> {
        endpoint.validate()?;
        let directory = tempfile::Builder::new().prefix("capsid-ssh-").tempdir()?;
        Ok(Self {
            endpoint,
            directory,
        })
    }

    pub(crate) fn connect(&self) -> Result<Stream> {
        let mut command = self
            .endpoint
            .ssh(&self.directory.path().join("control"), &[]);
        command
            .arg(self.endpoint.helper())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = command.spawn()?;
        let input = child
            .stdin
            .take()
            .ok_or_else(|| Error::internal("SSH stdin unavailable"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| Error::internal("SSH stdout unavailable"))?;
        Ok(Stream {
            inner: Framed::new(output, input),
            _child: child,
        })
    }
}

pub(crate) struct Stream {
    inner: Framed<ChildStdout, ChildStdin>,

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
    use crate::DEFAULT_SOCKET;

    fn endpoint(destination: &str) -> Endpoint {
        Endpoint {
            destination: destination.into(),
            socket: DEFAULT_SOCKET.into(),
            remote_capsid: "capsid".into(),
            config: None,
            sudo: false,
        }
    }

    #[test]
    fn test_only_unambiguous_ssh_destinations_are_accepted() {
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
    fn test_helper_arguments_cannot_become_shell_commands() {
        let mut value = endpoint("ssh://node");
        value.socket = "/tmp/a'; touch /tmp/injected; echo '".into();
        assert!(value.validate().is_ok());
        assert_eq!(
            value.helper(),
            format!(
                "exec 'capsid' --socket '/tmp/a'\\''; touch /tmp/injected; echo '\\''' transport --protocol {}",
                api::VERSION
            )
        );
    }
}
