use capsid_core::{ErrorReport as _, diagnostic, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{NodeId, bucket::HeldBlob};
use capsid_offsite::{File, PIECE_BYTES, Repository, Space, Uploads};

use crate::offsite::{
    carriers::{Carrier, Carriers},
    wire::{Answer, Ask},
};

// Has the first of `holders` that has an intact copy of a blob send it. Nothing
// if none of them does.
pub(crate) async fn send(
    carriers: &Carriers,
    repository: &Repository,
    uploads: &Uploads,
    blob: &HeldBlob,
    holders: &[NodeId],
) -> Option<File> {
    for holder in holders {
        match send_from(carriers, repository, uploads, blob, *holder).await {
            Ok(Some(file)) => return Some(file),
            Ok(None) => {}
            Err(error) => diagnostic::warning!(
                "worker {holder} did not send blob {} to the bucket: {}",
                blob.digest,
                error.report()
            ),
        }
    }
    None
}

async fn send_from(
    carriers: &Carriers,
    repository: &Repository,
    uploads: &Uploads,
    blob: &HeldBlob,
    holder: NodeId,
) -> Result<Option<File>> {
    let mut carrier = carriers.to(holder).await?;
    let Answer::Cut { cut } = carrier.ask(Ask::Cut { blob: blob.clone() }).await? else {
        return Err(carrier.unexpected());
    };
    let Some(cut) = cut else {
        return Ok(None);
    };
    if cut.digest != blob.digest {
        return Err(Error::corrupt("its copy is damaged"));
    }

    let space = Space::Project(blob.project);
    carrier
        .send(repository, uploads, space, cut)
        .await
        .map(Some)
}

// Has a worker fetch a blob from the bucket.
pub(crate) async fn fetch(
    carrier: &mut Carrier<'_>,
    repository: &Repository,
    blob: &HeldBlob,
    file: &File,
) -> Result<()> {
    let bytes = file.bytes;
    let hold = Ask::Hold {
        blob: blob.clone(),
        bytes,
    };
    let mut held = ask_held(carrier, hold).await?;
    for (which, digest) in file.pieces().iter().enumerate() {
        let offset = len_u64(which) * PIECE_BYTES;
        if held >= bytes.min(offset + PIECE_BYTES) {
            continue;
        }

        let ask = Ask::Fetch {
            blob: blob.clone(),
            bytes,
            offset,
            digest: digest.clone(),
            pass: repository.pass_to_get(file.space, digest),
        };
        held = ask_held(carrier, ask).await?;
    }

    if held < bytes {
        return Err(Error::corrupt(format!(
            "blob {} is longer than what the bucket has of it",
            blob.digest
        )));
    }
    Ok(())
}

async fn ask_held(carrier: &mut Carrier<'_>, ask: Ask) -> Result<u64> {
    match carrier.ask(ask).await? {
        Answer::Held { bytes } => Ok(bytes),
        _ => Err(carrier.unexpected()),
    }
}
