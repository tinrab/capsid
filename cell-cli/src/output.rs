use std::{
    error::Error as StdError,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use cell::{domain::RequestId, error::Error};
use serde::Serialize;

#[derive(Debug)]
struct ClosedStdout;

impl fmt::Display for ClosedStdout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("stdout closed")
    }
}

impl StdError for ClosedStdout {}

pub(crate) struct Output<W>(W);

pub(crate) fn stdout() -> Output<io::Stdout> {
    Output(io::stdout())
}

pub(crate) fn print_json(value: &impl Serialize) -> io::Result<()> {
    json(&mut stdout().lock(), value, true)
}

pub(crate) fn show(
    json: bool,
    value: &impl Serialize,
    text: impl FnOnce(&mut Output<io::StdoutLock<'static>>) -> io::Result<()>,
) -> io::Result<()> {
    if json {
        print_json(value)
    } else {
        text(&mut stdout().lock())
    }
}

pub(crate) fn announce(what: &str, id: RequestId, json: bool) {
    if !json {
        eprintln!("{what} request {id}");
    }
}

pub(crate) struct JsonFile {
    path: PathBuf,
    file: File,
    published: bool,
}

impl JsonFile {
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        Ok(Self {
            path: path.to_owned(),
            file,
            published: false,
        })
    }

    pub(crate) fn publish(mut self, value: &impl Serialize) -> io::Result<()> {
        json(&mut self.file, value, true)?;
        self.file.sync_all()?;
        File::open(
            self.path
                .parent()
                .filter(|v| !v.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?
        .sync_all()?;
        self.published = true;
        Ok(())
    }
}

impl Drop for JsonFile {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) fn json(
    writer: &mut impl Write,
    value: &impl Serialize,
    pretty: bool,
) -> io::Result<()> {
    // Keep codec errors separate from sink errors. serde_json's source chain
    // skips custom io::Error markers when it writes directly into a sink.
    let bytes = if pretty {
        serde_json::to_vec_pretty(value)
    } else {
        serde_json::to_vec(value)
    }
    .map_err(io::Error::other)?;
    writer.write_all(&bytes)?;
    writeln!(writer)
}

impl Output<io::Stdout> {
    pub(crate) fn lock(self) -> Output<io::StdoutLock<'static>> {
        Output(self.0.lock())
    }
}

impl<W: Write> Write for Output<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes).map_err(classify)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush().map_err(classify)
    }
}

fn classify(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::BrokenPipe {
        io::Error::new(io::ErrorKind::BrokenPipe, ClosedStdout)
    } else {
        error
    }
}

pub(crate) fn closed(error: &Error) -> bool {
    match error {
        Error::Io(error) => closed_io(error),
        _ => false,
    }
}

fn closed_io(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|inner| inner.is::<ClosedStdout>())
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use super::*;

    #[test]
    fn test_transport_failure_is_not_a_successful_stdout_close() -> io::Result<()> {
        let (mut stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = stream
            .write_all(b"transport")
            .err()
            .ok_or_else(|| io::Error::other("expected broken connection"))?;
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(!closed_io(&error));
        let error = Output(stream)
            .write_all(b"stdout")
            .err()
            .ok_or_else(|| io::Error::other("expected closed stdout"))?;
        assert!(closed(&error.into()));
        Ok(())
    }

    #[test]
    fn test_json_output_does_not_erase_the_stdout_close_marker() -> io::Result<()> {
        let (stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = json(&mut Output(stream), &vec![1, 2, 3], false)
            .err()
            .ok_or_else(|| io::Error::other("expected closed stdout"))?;
        assert!(closed(&error.into()));
        Ok(())
    }
}
