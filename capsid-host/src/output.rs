use std::{
    fs::File,
    io::{self, Read, Seek as _, SeekFrom},
    path::PathBuf,
    process::Command,
    sync::mpsc::{self, RecvTimeoutError, SyncSender},
    thread,
    time::Duration,
};

use capsid_core::{
    ErrorReport as _, diagnostic::Repeated, thread::JoinExt as _, throttle::Every, units::KIB,
};
use capsid_model::logs::RetainedLog;
use rustix::fs::{MemfdFlags, memfd_create};

use crate::{atomic_json, error::Result};

const LOG_FLUSH_INTERVAL: Duration = Duration::from_millis(200);

const DIAGNOSTIC_BYTES: u64 = 4 * KIB;

// What a child writes to standard error, held in memory, so that nobody has to
// read it while the child runs.
pub struct Diagnostic(File);

impl Diagnostic {
    pub fn of(command: &mut Command) -> io::Result<Self> {
        let file = File::from(memfd_create("diagnostic", MemfdFlags::CLOEXEC)?);
        command.stderr(file.try_clone()?);
        Ok(Self(file))
    }

    // The end of it, as one line.
    pub fn tail(mut self) -> io::Result<String> {
        let written = self.0.metadata()?.len();
        self.0
            .seek(SeekFrom::Start(written.saturating_sub(DIAGNOSTIC_BYTES)))?;
        let mut tail = Vec::new();
        self.0.read_to_end(&mut tail)?;
        Ok(String::from_utf8_lossy(&tail)
            .trim()
            .escape_debug()
            .to_string())
    }
}

// Copies a child's stdout and stderr into a retained log file, flushing at most
// every LOG_FLUSH_INTERVAL. A write that fails, for example on a full disk, is
// tried again, while the child's pipes stay open.
pub fn capture(
    stdout: impl Read + Send + 'static,
    stderr: impl Read + Send + 'static,
    path: PathBuf,
) -> thread::JoinHandle<Result<()>> {
    thread::spawn(move || {
        let (sender, receiver) = mpsc::sync_channel(8);
        let stdout = pipe(stdout, sender.clone());
        let stderr = pipe(stderr, sender);
        let mut log = RetainedLog::default();
        let mut flush = Every::new(LOG_FLUSH_INTERVAL);
        let mut failures = Repeated::default();
        let mut dirty = false;
        loop {
            match receiver.recv_timeout(LOG_FLUSH_INTERVAL) {
                Ok(bytes) => {
                    log.append(log.end, &bytes)?;
                    dirty = true;
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }

            if dirty && flush.due() {
                let written = atomic_json(&path, &log);
                dirty = written.is_err();
                failures.update(
                    "output capture",
                    written.err().map(|error| error.report().to_string()),
                );
            }
        }

        atomic_json(&path, &log)?;
        stdout.join_named("output capture stdout reader")??;
        stderr.join_named("output capture stderr reader")??;
        Ok(())
    })
}

fn pipe(
    mut reader: impl Read + Send + 'static,
    sender: SyncSender<Vec<u8>>,
) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || {
        let mut bytes = [0; 4096];
        loop {
            match reader.read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(count) => {
                    if sender.send(bytes[..count].to_vec()).is_err() {
                        return Ok(());
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_core::testing::Result;

    use super::*;
    use crate::read_json;

    // Output of three lines, during which the log's directory is missing.
    struct Child {
        lines: u8,

        directory: PathBuf,
    }

    impl Read for Child {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            self.lines += 1;
            match self.lines {
                1 => fs::remove_dir(&self.directory)?,
                3 => fs::create_dir(&self.directory)?,
                4 => return Ok(0),
                _ => {}
            }
            thread::sleep(2 * LOG_FLUSH_INTERVAL);
            bytes[0] = b'0' + self.lines;
            Ok(1)
        }
    }

    #[test]
    fn test_a_diagnostic_is_the_end_of_standard_error() -> Result {
        let mut command = Command::new("sh");
        command.args(["-c", "printf '%5000s' x >&2; echo 'no room' >&2"]);
        let diagnostic = Diagnostic::of(&mut command)?;
        assert!(command.status()?.success());
        let tail = diagnostic.tail()?;
        assert!(tail.ends_with("xno room"), "{tail}");
        Ok(())
    }

    #[test]
    fn test_a_failed_write_of_the_log_loses_no_output() -> Result {
        let scratch = tempfile::tempdir()?;
        let directory = scratch.path().join("logs");
        fs::create_dir(&directory)?;
        let path = directory.join("output.json");
        let child = Child {
            lines: 0,
            directory,
        };
        capture(child, io::empty(), path.clone()).join_named("capture")??;
        let log: RetainedLog = read_json(&path)?;
        assert_eq!(log.end, 3);
        Ok(())
    }
}
