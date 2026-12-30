use std::{fs::File, io, os::unix::fs::FileExt as _};

use capsid_core::{len_u64, units::bytes_usize};
use capsid_protocol::{ContentDigest, Hasher};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    index::{self, Space},
    repository::PIECE_BYTES,
};

// What a file is made of, for a host that doesn't have it to ask for its pieces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cut {
    pub digest: ContentDigest,

    pub bytes: u64,

    pub pieces: Vec<ContentDigest>,
}

impl Cut {
    pub fn of(file: &File) -> Result<Self> {
        let mut hasher = Hasher::default();
        let mut pieces = Vec::new();
        loop {
            let content = read_at(file, pieces.len())?;
            if content.is_empty() {
                break;
            }

            hasher.update(&content);
            pieces.push(ContentDigest::of(&content));
        }
        Ok(Self {
            digest: hasher.digest(),
            bytes: hasher.length(),
            pieces,
        })
    }

    // Reads a piece again, and fails if the file has changed.
    pub fn read(&self, file: &File, piece: usize) -> Result<Vec<u8>> {
        let digest = self
            .pieces
            .get(piece)
            .ok_or_else(|| Error::invalid(format!("the file has no piece {piece}")))?;
        let content = read_at(file, piece)?;
        if ContentDigest::of(&content) != *digest {
            return Err(Error::corrupt("the file changed while it was sent"));
        }
        Ok(content)
    }

    // Fails if a file can't be made of these pieces, since another host says what
    // they are.
    pub fn into_file(self, space: Space) -> Result<index::File> {
        let whole = match self.pieces.as_slice() {
            [piece] => *piece == self.digest,
            _ => true,
        };
        if !whole || len_u64(self.pieces.len()) != self.bytes.div_ceil(PIECE_BYTES) {
            return Err(Error::invalid(format!(
                "the pieces of {} don't make up its {} bytes",
                self.digest, self.bytes
            )));
        }
        Ok(index::File::new(
            space,
            self.digest,
            self.bytes,
            self.pieces,
        ))
    }
}

fn read_at(file: &File, piece: usize) -> io::Result<Vec<u8>> {
    let start = len_u64(piece) * PIECE_BYTES;
    let mut content = vec![0; bytes_usize(PIECE_BYTES)];
    let mut read = 0;
    while let Some(rest) = content.get_mut(read..).filter(|rest| !rest.is_empty()) {
        match file.read_at(rest, start + len_u64(read)) {
            Ok(0) => break,
            Ok(more) => read += more,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }

    content.truncate(read);
    Ok(content)
}
