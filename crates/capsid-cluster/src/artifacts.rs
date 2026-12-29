use capsid_artifact::{Incoming, Pieces};
use capsid_bundle as bundle;
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::image::ObjectSpec;
use capsid_protocol::ContentDigest;
use tokio::task;

// Copies a blob of an image, after the part that an earlier copy left, reading
// a piece at a time with `chunk(offset)`. Callers run it on a multi-thread
// runtime, since the writes block in place.
pub(crate) async fn fetch_blob<F, R>(pieces: &Pieces, blob: &ObjectSpec, mut chunk: F) -> Result<()>
where
    F: FnMut(u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    let mut held = task::block_in_place(|| pieces.held(&blob.digest, blob.bytes))?;
    while !pieces.holds(&blob.digest) {
        let data = chunk(held).await?;
        if data.is_empty() && held < blob.bytes {
            return Err(Error::invalid("a blob ended before its size"));
        }

        let piece = Incoming {
            digest: &blob.digest,
            bytes: blob.bytes,
            offset: held,
        };
        held = task::block_in_place(|| pieces.receive(piece, &data, |_| Ok(())))?;
    }
    Ok(())
}

// Copies a code bundle into this host's store, reading its stream a chunk at
// a time with `chunk(offset)`.
pub(crate) async fn fetch_bundle<F, R>(
    root: &StateRoot,
    id: &ContentDigest,
    mut chunk: F,
) -> Result<()>
where
    F: FnMut(u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    let mut stream = Vec::new();
    loop {
        let bytes = chunk(len_u64(stream.len())).await?;
        let last = bytes.len() < CHUNK_BYTES;
        stream.extend_from_slice(&bytes);
        if len_u64(stream.len()) > bundle::MAX_ARCHIVE_BYTES {
            return Err(Error::quota_exceeded("bundle archive exceeds its bound"));
        }

        if last {
            break;
        }
    }

    // Storing checks the archive against its identity.
    task::block_in_place(|| bundle::store(root, id, &mut stream.as_slice()))?;
    Ok(())
}
