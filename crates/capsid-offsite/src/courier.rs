use std::fmt;

use capsid_core::len_u64;
use capsid_protocol::ContentDigest;
use reqwest::Client;
use serde::{Deserialize, Serialize};

use crate::{
    bucket,
    error::{Error, Result},
    key::Piece,
    repository::PIECE_LIMIT,
};

// Writes or reads one piece for a while, for a host that has no credentials.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pass {
    pub piece: Piece,

    pub(crate) url: String,
}

// The URL is as good as the credentials for a while.
impl fmt::Debug for Pass {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Pass")
            .field("piece", &self.piece)
            .finish_non_exhaustive()
    }
}

// Carries pieces between this host and the bucket, each with a pass from the
// leader.
#[derive(Clone)]
pub struct Courier(Client);

impl Courier {
    pub fn create(roots: Option<&str>) -> Result<Self> {
        bucket::client(roots).map(Self)
    }

    // Answers how many bytes the bucket got.
    pub async fn put(&self, pass: &Pass, content: Vec<u8>) -> Result<u64> {
        let sealed = pass.piece.seal(content)?;
        let bytes = len_u64(sealed.len());
        bucket::put(&self.0, &pass.url, sealed.into()).await?;
        Ok(bytes)
    }

    pub async fn get(&self, pass: &Pass, digest: &ContentDigest) -> Result<Vec<u8>> {
        let name = pass.piece.name;
        let sealed = bucket::get(&self.0, &pass.url, PIECE_LIMIT)
            .await?
            .ok_or_else(|| Error::not_found(format!("the bucket has no piece {name}")))?;
        pass.piece.open(sealed.into(), digest)
    }
}
