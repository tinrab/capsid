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
