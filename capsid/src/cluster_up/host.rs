use std::{path::PathBuf, process::Stdio};

use capsid_client::{
    Client, DEFAULT_SOCKET,
    ssh::{self, quote},
};
use capsid_core::{len_u64, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::cluster_file::Host;
use tempfile::TempDir;
use tokio::{
    io::{
        AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWriteExt as _, BufReader, copy,
        empty,
    },
    process::{ChildStderr, Command},
    try_join,
};

use crate::output::Output;

// What a host may answer to one command, and in one line of its progress.
const MAX_ANSWER_BYTES: u64 = MIB;

const MAX_LINE_BYTES: u64 = 4096;

// `ssh` itself failed, rather than the command it ran.
const SSH_FAILED: i32 = 255;

// A host of the cluster file over the operator's `ssh`. Everything it answers
// is untrusted: a command for any host is built from the cluster file and
// this program's constants only.
pub(crate) struct Remote {
    pub(crate) name: String,

    endpoint: ssh::Endpoint,

    control: PathBuf,

    output: Output,
}

impl Remote {
    // Logs in to a host, and finds out whether commands there need `sudo`.
    // `directory` holds the connections of a run.
    pub(crate) async fn connect(
        host: &Host,
        config: Option<PathBuf>,
        directory: &TempDir,
        index: usize,
        output: Output,
    ) -> Result<Self> {
        let endpoint = ssh::Endpoint {
            destination: host.ssh(),
            socket: DEFAULT_SOCKET.into(),
            remote_capsid: "capsid".into(),
            config,
            sudo: false,
        };
        endpoint.validate()?;
        let mut remote = Self {
            name: host.name.to_string(),
            endpoint,
            control: directory.path().join(index.to_string()),
            output,
        };
        let uid = remote.run(&["id", "-u"]).await?;
        if uid.trim_ascii() != b"0" {
            remote.endpoint.sudo = true;
            remote.run(&["true"]).await.map_err(|error| {
                Error::denied(format!(
                    "{}: the login isn't root, and sudo wants a password",
                    remote.name
                ))
                .with_source(error)
            })?;
        }
        Ok(remote)
    }

    // The API of the daemon on this host.
    pub(crate) fn client(&self) -> Result<Client> {
        Ok(Client::ssh(self.endpoint.clone())?)
    }

    pub(crate) async fn run(&self, words: &[&str]) -> Result<Vec<u8>> {
        self.feed(words, &mut empty()).await
    }

    // Runs one command as root, with `input` on its standard input, and shows
    // what it says on standard error as this host's progress.
    pub(crate) async fn feed(
        &self,
        words: &[&str],
        input: &mut (impl AsyncRead + Unpin),
    ) -> Result<Vec<u8>> {
        let command: Vec<String> = words.iter().map(|word| quote(word)).collect();
        let sudo = if self.endpoint.sudo {
            "sudo -n -- "
        } else {
            ""
        };
        let mut child = self
            .ssh()
            .arg(format!("exec {sudo}{}", command.join(" ")))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let unavailable = || Error::internal("ssh has no standard streams");
        let mut stdin = child.stdin.take().ok_or_else(unavailable)?;
        let stdout = child.stdout.take().ok_or_else(unavailable)?;
        let stderr = child.stderr.take().ok_or_else(unavailable)?;
        let send = async {
            // A command that ends early closes its input; its status says why.
            let _ = copy(input, &mut stdin).await;
            let _ = stdin.shutdown().await;
            drop(stdin);
            Ok::<_, Error>(())
        };
        let receive = async {
            let mut answer = Vec::new();
            stdout
                .take(MAX_ANSWER_BYTES + 1)
                .read_to_end(&mut answer)
                .await?;
            if len_u64(answer.len()) > MAX_ANSWER_BYTES {
                return Err(Error::invalid(format!(
                    "{} answered more than {MAX_ANSWER_BYTES} bytes",
                    self.name
                )));
            }
            Ok(answer)
        };
        let ((), answer, last) = try_join!(send, receive, self.progress(stderr))?;
        let status = child.wait().await?;
        if status.success() {
            return Ok(answer);
        }

        let what = if status.code() == Some(SSH_FAILED) {
            "ssh failed"
        } else {
            words.first().copied().unwrap_or("the command")
        };
        Err(Error::precondition_failed(format!(
            "{}: {what}: {}",
            self.name,
            last.unwrap_or_else(|| status.to_string())
        )))
    }

    fn ssh(&self) -> Command {
        self.endpoint.ssh(&self.control, &["-o", "BatchMode=yes"])
    }

    // Shows the lines of standard error under the host's name, and returns the
    // last one.
    async fn progress(&self, stderr: ChildStderr) -> Result<Option<String>> {
        let mut lines = BufReader::new(stderr);
        let mut last = None;
        loop {
            let mut line = Vec::new();
            let read = (&mut lines)
                .take(MAX_LINE_BYTES)
                .read_until(b'\n', &mut line)
                .await?;
            if read == 0 {
                return Ok(last);
            }

            let line = printable(&line);
            if !line.is_empty() {
                self.output.progress(format_args!("{}: {line}", self.name));
                last = Some(line);
            }
        }
    }
}

// A line of a host for the operator's terminal, without the control
// characters that would steer it.
pub(crate) fn printable(line: &[u8]) -> String {
    String::from_utf8_lossy(line)
        .chars()
        .filter(|character| !character.is_control())
        .collect::<String>()
        .trim()
        .to_owned()
}
