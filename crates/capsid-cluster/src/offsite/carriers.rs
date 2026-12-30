use std::{
    collections::HashMap,
    mem,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_attachment::{Broker, Channel, Operation};
use capsid_core::sync::lock;
use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use capsid_model::{NodeId, ProjectId};
use capsid_offsite::{Cut, File, Repository, Space};

use crate::offsite::{
    job::Sending,
    wire::{self, Answer, Ask, Opening},
};

// How long a worker may take to cut a large file, or to send a piece through a
// slow uplink with every retry.
const ANSWER_TIMEOUT: Duration = Duration::from_mins(15);

// The channels to the workers that carry files between them and the bucket.
pub(crate) struct Carriers {
    broker: Arc<Broker>,

    roots: Option<String>,

    // Channels that nobody uses now.
    idle: Mutex<HashMap<NodeId, Vec<Channel>>>,
}

impl Carriers {
    pub(crate) fn new(broker: Arc<Broker>, repository: &Repository) -> Self {
        Self {
            broker,
            roots: repository.bucket().roots().map(str::to_owned),
            idle: Mutex::default(),
        }
    }

    pub(crate) fn close_idle(&self) {
        lock(&self.idle).clear();
    }

    pub(crate) async fn to(&self, node: NodeId) -> Result<Carrier<'_>> {
        let idle = lock(&self.idle).get_mut(&node).and_then(Vec::pop);
        let channel = if let Some(channel) = idle {
            channel
        } else {
            let mut channel = self
                .broker
                .open_worker(ProjectId::DEFAULT, node, Operation::Offsite)
                .await?;
            let opening = Opening {
                roots: self.roots.clone(),
            };
            wire::write(&mut channel, &opening).await?;
            channel
        };
        Ok(Carrier {
            carriers: self,
            node,
            channel: Some(channel),
        })
    }
}

// The use of a channel to one worker, which is given back unless it broke.
pub(crate) struct Carrier<'a> {
    carriers: &'a Carriers,

    node: NodeId,

    channel: Option<Channel>,
}

impl Drop for Carrier<'_> {
    fn drop(&mut self) {
        if let Some(channel) = self.channel.take() {
            lock(&self.carriers.idle)
                .entry(self.node)
                .or_default()
                .push(channel);
        }
    }
}

impl Carrier<'_> {
    pub(crate) async fn ask(&mut self, ask: Ask) -> Result<Answer> {
        // It stays out of the way of others while an answer is due, so one that is
        // given up between a question and its answer is never used again.
        let mut channel = mem::take(&mut self.channel)
            .ok_or_else(|| Error::busy("the channel to the worker broke"))?;
        let asked = with_deadline(ANSWER_TIMEOUT, "a worker's answer about a backup", async {
            wire::write(&mut channel, &ask).await?;
            wire::read(&mut channel).await
        });
        let answer = asked.await??;
        self.channel = Some(channel);
        match answer {
            Answer::Failed { failure } => Err(failure.error()),
            answer => Ok(answer),
        }
    }

    // Has the worker send what the bucket lacks of the file that it cut last.
    pub(crate) async fn send(
        &mut self,
        sending: &Sending<'_>,
        space: Space,
        cut: Cut,
    ) -> Result<File> {
        let uploads = &sending.known.uploads;
        let file = cut.into_file(space)?;
        for (piece, digest) in file.pieces().iter().enumerate() {
            let Some(pass) = sending.repository.pass_to_put(uploads, space, digest) else {
                continue;
            };
            let name = pass.piece.name;
            let Answer::Sent { bytes } = self.ask(Ask::Send { piece, pass }).await? else {
                return Err(self.unexpected());
            };
            uploads.add(name, bytes);
        }
        Ok(file)
    }

    pub(crate) fn unexpected(&self) -> Error {
        Error::unexpected_reply(format_args!("worker {}", self.node))
    }
}
