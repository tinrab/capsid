use std::fs::File;

use capsid_artifact::blob::Blobs;
use capsid_attachment::Failure;
use capsid_core::IgnoreNotFound as _;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::bucket::{HeldBlob, Piece};
use capsid_offsite::{Courier, Cut};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    task,
};

use crate::offsite::wire::{self, Answer, Ask, Opening};

// Serves the leader until it closes the channel.
pub(crate) async fn serve(
    root: &StateRoot,
    channel: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> Result<()> {
    let Opening { roots } = wire::read(channel).await?;
    let mut serving = Serving {
        root,
        courier: Courier::create(roots.as_deref())?,
        opened: None,
    };
    while let Some(ask) = wire::next(channel).await? {
        let answer = serving
            .answer(ask)
            .await
            .unwrap_or_else(|error| Answer::Failed {
                failure: Failure::of(&error),
            });
        wire::write(channel, &answer).await?;
    }
    Ok(())
}

struct Opened {
    file: File,

    cut: Cut,
}

struct Serving<'a> {
    root: &'a StateRoot,

    courier: Courier,

    opened: Option<Opened>,
}

impl Serving<'_> {
    async fn answer(&mut self, ask: Ask) -> Result<Answer> {
        match ask {
            Ask::Cut { blob } => {
                self.opened = None;
                let blobs = Blobs::of(self.root, blob.project);
                self.opened = task::spawn_blocking(move || open(&blobs, &blob)).await??;
                Ok(Answer::Cut {
                    cut: self.opened.as_ref().map(|opened| opened.cut.clone()),
                })
            }
            Ask::Send { piece, pass } => {
                let opened = self
                    .opened
                    .as_ref()
                    .ok_or_else(|| Error::invalid("no file is open to send"))?;
                let content = task::block_in_place(|| opened.cut.read(&opened.file, piece))?;
                let bytes = self.courier.put(&pass, content).await?;
                Ok(Answer::Sent { bytes })
            }
            Ask::Hold { blob, bytes } => self.receive(blob, bytes, 0, Vec::new()).await,
            Ask::Fetch {
                blob,
                bytes,
                offset,
                digest,
                pass,
            } => {
                let content = self.courier.get(&pass, &digest).await?;
                self.receive(blob, bytes, offset, content).await
            }
        }
    }

    // Adds what a blob lacks of `content`, which starts at `offset`.
    async fn receive(
        &self,
        blob: HeldBlob,
        bytes: u64,
        offset: u64,
        content: Vec<u8>,
    ) -> Result<Answer> {
        let blobs = Blobs::of(self.root, blob.project);
        let received = move || {
            let held = blobs.held(&blob.digest, bytes)?;
            let known = usize::try_from(held.saturating_sub(offset))?;
            let piece = Piece {
                digest: blob.digest,
                bytes,
                offset: held,
            };
            blobs.receive(&piece, content.get(known..).unwrap_or_default())
        };
        Ok(Answer::Held {
            bytes: task::spawn_blocking(received).await??,
        })
    }
}

fn open(blobs: &Blobs, blob: &HeldBlob) -> Result<Option<Opened>> {
    let Some(file) = File::open(blobs.path(&blob.digest)).ignore_not_found()? else {
        return Ok(None);
    };
    let cut = Cut::of(&file)?;
    Ok(Some(Opened { file, cut }))
}
