use capsid_core::units::bytes_usize;
use capsid_protocol::ContentDigest;
use tokio::sync::Mutex;

use crate::{
    error::{Error, Result},
    index::{File, Files, Space},
    repository::{PIECE_BYTES, Repository},
};

// Reads the files of one backup in parts of any size.
pub struct Reader {
    repository: Repository,

    files: Files,

    // The piece that was read last, which the next part is most likely in.
    opened: Mutex<Option<(Space, ContentDigest, Vec<u8>)>>,
}

impl Reader {
    pub fn new(repository: Repository, files: Files) -> Self {
        Self {
            repository,
            files,
            opened: Mutex::default(),
        }
    }

    pub fn repository(&self) -> &Repository {
        &self.repository
    }

    pub fn file(&self, space: Space, digest: &ContentDigest) -> Option<&File> {
        self.files.get(space, digest)
    }

    pub fn has(&self, space: Space, digest: &ContentDigest) -> bool {
        self.file(space, digest).is_some()
    }

    // `limit` bytes of a file from `offset` on, or fewer at its end.
    pub async fn read(
        &self,
        space: Space,
        digest: &ContentDigest,
        offset: u64,
        limit: usize,
    ) -> Result<Vec<u8>> {
        let file = self
            .file(space, digest)
            .ok_or_else(|| Error::not_found(format!("the backup doesn't have {digest}")))?;
        let mut opened = self.opened.lock().await;
        let mut read = Vec::new();
        let first = bytes_usize(offset / PIECE_BYTES);
        let mut skipped = bytes_usize(offset % PIECE_BYTES);
        for piece in file.pieces().iter().skip(first) {
            let content = match &mut *opened {
                Some((of, held, content)) if *of == space && held == piece => content,
                other => {
                    let content = self.repository.piece(space, piece).await?;
                    &mut other.insert((space, piece.clone(), content)).2
                }
            };
            let rest = content.get(skipped..).unwrap_or_default();
            read.extend(rest.iter().take(limit - read.len()));
            skipped = 0;
            if read.len() == limit {
                break;
            }
        }
        Ok(read)
    }
}
