use std::{
    io::{self, Read},
    path::PathBuf,
    sync::mpsc::{self, RecvTimeoutError, SyncSender},
    thread,
    time::{Duration, Instant},
};

use capsid_model::logs::RetainedLog;

use crate::{
    atomic_json,
    error::{Error, Result},
};

const LOG_FLUSH_INTERVAL: Duration = Duration::from_millis(200);

// Copies a child's stdout and stderr into a retained log file, flushing at most
// every LOG_FLUSH_INTERVAL.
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
        let mut last_flush = Instant::now();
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
            if dirty && last_flush.elapsed() >= LOG_FLUSH_INTERVAL {
                atomic_json(&path, &log)?;
                last_flush = Instant::now();
                dirty = false;
            }
        }

        stdout
            .join()
            .map_err(|_| Error::internal("output capture stdout reader panicked"))??;
        stderr
            .join()
            .map_err(|_| Error::internal("output capture stderr reader panicked"))??;
        Ok(atomic_json(&path, &log)?)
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
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    })
}
