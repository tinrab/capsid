//! Only an actual closed stdout is a successful early consumer exit. Transport
//! and filesystem BrokenPipe errors must retain their failure status.

use std::{
    error::Error,
    fmt,
    io::{self, Write},
};

#[derive(Debug)]
struct ClosedStdout;
impl fmt::Display for ClosedStdout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("stdout closed")
    }
}
impl Error for ClosedStdout {}

pub(crate) struct Output<W>(W);
pub(crate) fn stdout() -> Output<io::Stdout> {
    Output(io::stdout())
}
/// Reserve an exchange file before changing credentials. Drop removes incomplete output.
pub(crate) struct JsonFile {
    path: std::path::PathBuf,
    file: std::fs::File,
    published: bool,
}
impl JsonFile {
    pub fn create(path: &std::path::Path) -> io::Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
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
    pub fn publish(mut self, value: &impl serde::Serialize) -> io::Result<()> {
        json(&mut self.file, value, true)?;
        self.file.sync_all()?;
        std::fs::File::open(
            self.path
                .parent()
                .filter(|v| !v.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new(".")),
        )?
        .sync_all()?;
        self.published = true;
        Ok(())
    }
}
impl Drop for JsonFile {
    fn drop(&mut self) {
        if !self.published {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
pub(crate) fn json(
    writer: &mut impl Write,
    value: &impl serde::Serialize,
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
    pub fn lock(self) -> Output<io::StdoutLock<'static>> {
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
pub(crate) fn closed(error: &(dyn Error + 'static)) -> bool {
    if error.is::<ClosedStdout>() {
        return true;
    }
    if let Some(error) = error.downcast_ref::<io::Error>()
        && let Some(inner) = error.get_ref()
    {
        return closed(inner);
    }
    error.source().is_some_and(closed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn transport_failure_is_not_a_successful_stdout_close() -> io::Result<()> {
        let (mut stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = stream
            .write_all(b"transport")
            .err()
            .ok_or_else(|| io::Error::other("expected broken connection"))?;
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(!closed(&error));
        let error = Output(stream)
            .write_all(b"stdout")
            .err()
            .ok_or_else(|| io::Error::other("expected closed stdout"))?;
        assert!(closed(&error));
        Ok(())
    }

    #[test]
    fn json_output_does_not_erase_the_stdout_close_marker() -> io::Result<()> {
        let (stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = json(&mut Output(stream), &vec![1, 2, 3], false)
            .err()
            .ok_or_else(|| io::Error::other("expected closed stdout"))?;
        assert!(closed(&error));
        Ok(())
    }
}
