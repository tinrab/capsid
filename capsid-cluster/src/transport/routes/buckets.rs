use std::time::Instant;

use capsid_artifact::blob::Blobs;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    BucketOperation, GuestCall, GuestOperation, GuestReply,
    blobs::{BlobReply, BlobRequest, BlobStep},
    calls::GuestCallRequest,
};
use capsid_identity::PeerDigest;
use capsid_model::bucket::Access;
use hyper::{body::Incoming, http::Request};

use crate::{
    controllers::blobs::{self, Blob, Hold, Holding, SLICE},
    transport::{
        Connection,
        routes::{body, controller_member, parse, submit},
    },
};

pub(crate) async fn hold(request: Request<Incoming>, connection: &Connection) -> Result<Holding> {
    controller_member(connection).await?;
    let hold: Hold = parse(
        &body(request, Route::ControllerBlob).await?,
        "invalid blob request",
    )?;
    blobs::hold(
        &connection.root,
        &connection.controllers,
        &connection.identity,
        &hold,
    )
    .await
}

// What a step needs the binding to allow, with what it says of the object.
fn admission(step: &BlobStep) -> BucketOperation {
    let (access, digest, bytes) = match step {
        BlobStep::Read { digest, .. } => (Access::Read, Some(digest.clone()), None),
        BlobStep::Append { bytes, .. } => (Access::Write, None, *bytes),
        BlobStep::Join { bytes, .. } => (Access::Write, None, Some(*bytes)),
        BlobStep::Spread { digest, bytes } => (Access::Write, Some(digest.clone()), Some(*bytes)),
        BlobStep::Finish { .. } | BlobStep::Discard { .. } => (Access::Write, None, None),
    };
    BucketOperation::Admit {
        access,
        digest,
        bytes,
    }
}

// The leader keeps a guest's uploads and serves its reads; the control actor
// only checks that the attempt binds the bucket.
pub(crate) async fn blob(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<BlobReply> {
    let peer = connection.admit(Route::BucketBlob, peer).await?;
    let BlobRequest {
        session,
        instance,
        attempt,
        bucket,
        step,
    } = parse(
        &body(request, Route::BucketBlob).await?,
        "invalid bucket blob request",
    )?;
    let admit = GuestCallRequest {
        session,
        call: GuestCall {
            instance,
            attempt,
            script: None,
            operation: GuestOperation::Bucket {
                bucket,
                operation: admission(&step),
            },
        },
    };
    let GuestReply::Admitted { project, most } = submit(connection, peer, admit).await? else {
        return Err(Error::internal(
            "guest authority returned an unexpected reply",
        ));
    };

    let files = Blobs::of(&connection.root, project);
    let transfers = &connection.operations;
    match step {
        BlobStep::Append {
            upload,
            offset,
            data,
            ..
        } => transfers
            .transfer(move || files.append(upload, offset, &data, most))
            .await
            .map(BlobReply::Held),
        BlobStep::Finish { upload } => {
            let (digest, bytes) = transfers.transfer(move || files.finish(upload)).await?;
            Ok(BlobReply::Blob { digest, bytes })
        }
        BlobStep::Join { upload, parts, .. } => {
            let (digest, bytes) = transfers
                .transfer(move || files.join(upload, &parts, most))
                .await?;
            Ok(BlobReply::Blob { digest, bytes })
        }
        BlobStep::Spread { digest, bytes } => {
            let blob = Blob {
                project,
                digest: &digest,
                bytes,
            };
            let held = blobs::spread(
                &connection.root,
                &connection.authority,
                &connection.controllers,
                blob,
            )
            .await?;
            Ok(BlobReply::Spread(held))
        }
        BlobStep::Discard { upload } => {
            transfers.transfer(move || files.discard(upload)).await?;
            Ok(BlobReply::Done)
        }
        BlobStep::Read {
            digest,
            bytes,
            offset,
        } => {
            let blob = Blob {
                project,
                digest: &digest,
                bytes,
            };
            let until = Some(Instant::now() + SLICE);
            let held = blobs::obtain(
                &connection.root,
                &connection.authority,
                &connection.controllers,
                blob,
                until,
            )
            .await?;
            if !held {
                return Err(Error::busy(
                    "the object is still on its way to the leader; ask again",
                ));
            }

            transfers
                .transfer(move || files.read(&digest, offset, CHUNK_BYTES))
                .await
                .map(BlobReply::Data)
        }
    }
}
