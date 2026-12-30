use std::{fs::File, io::Write as _};

use capsid_artifact::blob::Blobs;
use capsid_attachment::Failure;
use capsid_core::{IgnoreNotFound as _, len_u64};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::bucket::{HeldBlob, Piece};
use capsid_offsite::{Courier, Cut};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    task,
};

use crate::offsite::wire::{self, Answer, Ask, OpenedObject, Opening, ShardName};

// Serves the leader until it closes the channel.
pub(crate) async fn serve(
    root: &StateRoot,
    shards: &Shards,
    channel: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> Result<()> {
    let Opening { roots } = wire::read(channel).await?;
    let mut serving = Serving {
        root,
        shards,
        courier: Courier::create(roots.as_deref())?,
        opened: None,
        fetched: None,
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

// What the last answer opened.
struct Opened {
    file: File,

    cut: Cut,
}

impl Opened {
    fn create(file: File) -> Result<Self> {
        let cut = Cut::of(&file)?;
        Ok(Self { file, cut })
    }
}

struct Serving<'a> {
    root: &'a StateRoot,

    shards: &'a Shards,

    courier: Courier,

    // The file that goes to the bucket.
    opened: Option<Opened>,

    // The file that comes back from the bucket.
    fetched: Option<File>,
}

impl Serving<'_> {
    async fn answer(&mut self, ask: Ask) -> Result<Answer> {
        match ask {
            Ask::OpenBlob { blob } => {
                self.opened = None;
                let blobs = Blobs::of(self.root, blob.project);
                self.opened = task::spawn_blocking(move || open_blob(&blobs, &blob)).await??;
                Ok(Answer::Blob {
                    cut: self.opened.as_ref().map(|opened| opened.cut.clone()),
                })
            }
            Ask::ListObjects { shard } => {
                let shards = self.shards.clone();
                let versions =
                    task::spawn_blocking(move || shards.inventory(shard.class, shard.index));
                Ok(Answer::Objects {
                    versions: versions.await??,
                })
            }
            Ask::OpenObject { shard, name } => self.open_object(shard, name).await,
            Ask::Send { piece, pass } => {
                let opened = self
                    .opened
                    .as_ref()
                    .ok_or_else(|| Error::invalid("no file is open to send"))?;
                let content = task::block_in_place(|| opened.cut.read(&opened.file, piece))?;
                let bytes = self.courier.put(&pass, content).await?;
                Ok(Answer::Sent { bytes })
            }
            Ask::HoldBlob { blob, bytes } => self.receive(blob, bytes, 0, Vec::new()).await,
            Ask::FetchBlob {
                blob,
                bytes,
                offset,
                digest,
                pass,
            } => {
                let content = self.courier.get(&pass, &digest).await?;
                self.receive(blob, bytes, offset, content).await
            }
            Ask::Fetch {
                offset,
                digest,
                pass,
            } => {
                let content = self.courier.get(&pass, &digest).await?;
                task::block_in_place(|| self.append(offset, &content))
            }
            Ask::InstallObject {
                shard,
                name,
                object,
            } => {
                let mut file = self
                    .fetched
                    .take()
                    .ok_or_else(|| Error::invalid("no file was fetched to install"))?;
                let shards = self.shards.clone();
                let ShardName { class, index } = shard;
                task::spawn_blocking(move || {
                    shards.restore_object(class, index, &name, &object, &mut file)
                })
                .await??;
                Ok(Answer::Installed)
            }
        }
    }

    async fn open_object(&mut self, shard: ShardName, name: String) -> Result<Answer> {
        self.opened = None;
        let shards = self.shards.clone();
        let copied = task::spawn_blocking(move || {
            let copied = shards.copy_object(shard.class, shard.index, &name)?;
            copied
                .map(|(object, file)| Ok::<_, Error>((object, Opened::create(file)?)))
                .transpose()
        });
        let opened = copied.await??.map(|(object, opened)| OpenedObject {
            object,
            cut: self.opened.insert(opened).cut.clone(),
        });
        Ok(Answer::Object { opened })
    }

    // Adds a piece to the file that is being fetched.
    fn append(&mut self, offset: u64, content: &[u8]) -> Result<Answer> {
        if offset == 0 {
            self.fetched = Some(tempfile::tempfile_in(&**self.root)?);
        }

        let file = self
            .fetched
            .as_mut()
            .filter(|file| {
                file.metadata()
                    .is_ok_and(|metadata| metadata.len() == offset)
            })
            .ok_or_else(|| {
                Error::invalid(format!("the file fetched last doesn't end at {offset}"))
            })?;
        file.write_all(content)?;
        Ok(Answer::Held {
            bytes: offset + len_u64(content.len()),
        })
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
                // The rest of the content fits only there, also if less is held.
                offset: held.max(offset),
            };
            blobs.receive(&piece, content.get(known..).unwrap_or_default())
        };
        Ok(Answer::Held {
            bytes: task::spawn_blocking(received).await??,
        })
    }
}

fn open_blob(blobs: &Blobs, blob: &HeldBlob) -> Result<Option<Opened>> {
    File::open(blobs.path(&blob.digest))
        .ignore_not_found()?
        .map(Opened::create)
        .transpose()
}
