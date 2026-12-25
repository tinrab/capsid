use std::{io, io::Write as _, path::PathBuf, sync::Arc};

use capsid_core::{ErrorReport as _, diagnostic, files::atomic_write};
use capsid_database::{Result, StoreError};
use capsid_raft::{BasicNode, MemberId, Request, Response, Transport};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

// A raft request, or the answer to one, with the era of the group it belongs to. A
// group that was restored or rebuilt has a newer era than the controllers it lost.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fenced<T> {
    pub era: u64,

    // `None` in the answer to a request of another era.
    pub message: Option<T>,
}

// Carries requests to the other controllers, which each side has proved to be.
pub trait Peers: Clone + Send + Sync + 'static {
    fn call(
        &self,
        address: &str,
        request: Fenced<Request>,
    ) -> impl Future<Output = io::Result<Fenced<Response>>> + Send;
}

pub(crate) fn replaced() -> StoreError {
    StoreError::conflict(
        "the controllers of this state directory were replaced by a restored or rebuilt cluster; join it with `capsid node join-controller --replace`",
    )
}

// Keeps what this controller knows of its group's era.
pub(crate) struct Fence {
    era: u64,

    // Where the era that replaced this one is written, which a start refuses.
    marker: PathBuf,

    replaced: watch::Sender<bool>,
}

impl Fence {
    pub(crate) fn new(era: u64, marker: PathBuf) -> Self {
        Self {
            era,
            marker,
            replaced: watch::Sender::new(false),
        }
    }

    pub(crate) fn era(&self) -> u64 {
        self.era
    }

    pub(crate) fn seal<T>(&self, message: T) -> Fenced<T> {
        Fenced {
            era: self.era,
            message: Some(message),
        }
    }

    // What a controller sent, if it is of the same era. One of a newer era ends
    // this controller, for good.
    pub(crate) fn open<T>(&self, received: Fenced<T>) -> Result<Option<T>> {
        if received.era > self.era {
            self.replace(received.era);
            return Err(replaced());
        }
        Ok(received.message.filter(|_| received.era == self.era))
    }

    fn replace(&self, era: u64) {
        let recorded = atomic_write(&self.marker, |file| writeln!(file, "{era}"));
        // Without the marker a restart meets the newer era again.
        if let Err(error) = recorded {
            diagnostic::warning!("recording era {era}: {}", error.report());
        }

        self.replaced.send_replace(true);
    }

    pub(crate) fn is_replaced(&self) -> bool {
        *self.replaced.borrow()
    }

    pub(crate) async fn replaced(&self) {
        let mut replaced = self.replaced.subscribe();
        // The sender lives as long as `self`.
        let _ = replaced.wait_for(|replaced| *replaced).await;
    }
}

// The transport that the raft sees, which knows nothing of eras.
pub(crate) struct FencedPeers<P> {
    pub(crate) peers: P,

    pub(crate) fence: Arc<Fence>,
}

impl<P: Clone> Clone for FencedPeers<P> {
    fn clone(&self) -> Self {
        Self {
            peers: self.peers.clone(),
            fence: Arc::clone(&self.fence),
        }
    }
}

impl<P: Peers> Transport for FencedPeers<P> {
    async fn call(
        &self,
        _target: MemberId,
        node: &BasicNode,
        request: Request,
    ) -> io::Result<Response> {
        let answer = self
            .peers
            .call(&node.addr, self.fence.seal(request))
            .await?;
        self.fence
            .open(answer)
            .map_err(StoreError::into_io)?
            .ok_or_else(|| StoreError::authority("a controller of an older era answered").into_io())
    }
}

#[cfg(test)]
mod tests;
