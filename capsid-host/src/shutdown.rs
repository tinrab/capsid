use std::io;

use tokio::signal::unix::{Signal, SignalKind, signal};

// SIGTERM or SIGINT asks a long-running node process to stop. Listening starts
// when the value is created, so a signal that arrives mid-request is kept.
pub struct Shutdown {
    terminate: Signal,

    interrupt: Signal,
}

impl Shutdown {
    pub fn listen() -> io::Result<Self> {
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    pub async fn requested(&mut self) {
        tokio::select! {
            _ = self.terminate.recv() => {}
            _ = self.interrupt.recv() => {}
        }
    }
}
