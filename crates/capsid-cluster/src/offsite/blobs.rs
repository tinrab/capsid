use capsid_core::{ErrorReport as _, diagnostic, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{NodeId, bucket::HeldBlob};
use capsid_offsite::{File, PIECE_BYTES, Repository, Space};
use capsid_store::NamedBlob;
use futures_util::{StreamExt as _, stream};

use crate::offsite::{
    CONCURRENT_FILES,
    carriers::Carrier,
    job::{Sending, Sent},
    refill::Filling,
    wire::{Answer, Ask},
    with_store,
};

// Has the workers send what the bucket lacks of the objects of buckets.
pub(crate) async fn send(sending: &Sending<'_>, sent: &mut Sent) -> Result<()> {
    let named = with_store(sending.authority, |store| Ok(store.named_blobs()?)).await?;
    let owner = |named: &NamedBlob| format!("object {}", named.object);
    let mut lacking = Vec::new();
    for named in named {
        let space = Space::Project(named.blob.project);
        match sending.there(space, &named.blob.digest) {
            Some(file) => sent.add(owner(&named), Some(file)),
            None => lacking.push(named),
        }
    }

    let lacking = with_store(sending.authority, |store| {
        lacking
            .into_iter()
            .map(|named| Ok((store.live_blob_holders(&named.blob)?, named)))
            .collect::<Result<Vec<_>>>()
    })
    .await?;
    let files = lacking.into_iter().map(async |(holders, named)| {
        let file = send_from_any(sending, &named, &holders).await;
        (owner(&named), file)
    });
    let mut files = stream::iter(files).buffer_unordered(CONCURRENT_FILES);
    while let Some((owner, file)) = files.next().await {
        sent.add(owner, file);
    }
    Ok(())
}

// Has the first of `holders` that has an intact copy of a blob send it. Nothing
// if none of them does.
async fn send_from_any(
    sending: &Sending<'_>,
    named: &NamedBlob,
    holders: &[NodeId],
) -> Option<File> {
    for holder in holders {
        match send_from(sending, named, *holder).await {
            Ok(Some(file)) => return Some(file),
            Ok(None) => {}
            Err(error) => diagnostic::warning!(
                "worker {holder} did not send blob {} to the bucket: {}",
                named.blob.digest,
                error.report()
            ),
        }
    }
    None
}

async fn send_from(
    sending: &Sending<'_>,
    named: &NamedBlob,
    holder: NodeId,
) -> Result<Option<File>> {
    let blob = &named.blob;
    let mut carrier = sending.carriers.to(holder).await?;
    let Answer::Blob { cut } = carrier.ask(Ask::OpenBlob { blob: blob.clone() }).await? else {
        return Err(carrier.unexpected());
    };
    let Some(cut) = cut else {
        return Ok(None);
    };
    if cut.digest != blob.digest || cut.bytes != named.bytes {
        return Err(Error::corrupt("its copy is damaged"));
    }

    carrier
        .send(sending, Space::Project(blob.project), cut)
        .await
        .map(Some)
}

// Has a worker fetch a blob that no worker has any more.
pub(crate) async fn restore(filling: &Filling<'_>, blob: &HeldBlob, bytes: u64) -> Result<bool> {
    let space = Space::Project(blob.project);
    let file = filling.reader.file(space, &blob.digest);
    let Some(file) = file.filter(|file| file.bytes == bytes) else {
        return Ok(false);
    };
    let node = {
        let blob = blob.clone();
        with_store(filling.authority, move |store| {
            let holders = store.blob_holders(blob.project, Some(&blob.digest), None, 1)?;
            holders
                .first()
                .copied()
                .ok_or_else(|| Error::busy("no worker takes objects of buckets"))
        })
        .await?
    };
    let mut carrier = filling.carriers.to(node).await?;
    fetch(&mut carrier, filling.reader.repository(), blob, file).await?;
    let blob = blob.clone();
    with_store(filling.authority, move |store| {
        Ok(store.blob_restored(node, &blob, bytes)?)
    })
    .await?;
    Ok(true)
}

async fn fetch(
    carrier: &mut Carrier<'_>,
    repository: &Repository,
    blob: &HeldBlob,
    file: &File,
) -> Result<()> {
    let bytes = file.bytes;
    let hold = Ask::HoldBlob {
        blob: blob.clone(),
        bytes,
    };
    let mut held = ask_held(carrier, hold).await?;
    for (which, digest) in file.pieces().iter().enumerate() {
        let offset = len_u64(which) * PIECE_BYTES;
        if held >= bytes.min(offset + PIECE_BYTES) {
            continue;
        }

        let ask = Ask::FetchBlob {
            blob: blob.clone(),
            bytes,
            offset,
            digest: digest.clone(),
            pass: repository.pass_to_get(file.space, digest),
        };
        held = ask_held(carrier, ask).await?;
    }

    if held < bytes {
        return Err(Error::busy(format!(
            "blob {} did not arrive whole",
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
