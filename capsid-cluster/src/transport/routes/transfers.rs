use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use capsid_cluster_protocol::Route;
use capsid_core::sync;
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_identity::PeerDigest;
use capsid_transfer::Step;
use hyper::{body::Incoming, http::Request};

use crate::{
    dispatch::{
        Artifact, DatasetCheck, DatasetChecked, DatasetStep, DatasetUpload, Progress, Subject,
        Upload, UploadCheck, UploadTarget,
    },
    transport::{
        Connection,
        routes::{body, parse, submit, worker},
    },
};

// Files are read and written here, so the control loop only checks requests.
pub(crate) async fn artifact(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Vec<u8>> {
    let source = worker::<Artifact>(
        request,
        Route::Artifact,
        peer,
        connection,
        "invalid artifact request",
    )
    .await?;
    let root = Arc::clone(&connection.root);
    connection
        .operations
        .transfer(move || source.read(&root))
        .await
}

// The files of one upload have one writer: a step that is sent again waits
// for the first to end.
struct Writing {
    uploads: Arc<Mutex<HashSet<Subject>>>,
    subject: Subject,
}

impl Writing {
    fn start(uploads: &Arc<Mutex<HashSet<Subject>>>, subject: Subject) -> Result<Self> {
        if !sync::lock(uploads).insert(subject) {
            return Err(Error::busy(
                "an earlier step of this upload is still running",
            ));
        }
        Ok(Self {
            uploads: Arc::clone(uploads),
            subject,
        })
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        sync::lock(&self.uploads).remove(&self.subject);
    }
}

pub(crate) async fn upload(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<bool> {
    let peer = connection.admit(Route::Upload, peer).await?;
    let Upload {
        session,
        subject,
        step,
    } = parse(
        &body(request, Route::Upload).await?,
        "invalid upload request",
    )?;
    let check = |progress| {
        let check = UploadCheck {
            session,
            subject,
            progress,
        };
        submit(connection, peer.clone(), check)
    };
    if let Step::Fail { reason } = step {
        check(Progress::Failed { reason }).await?;
        return Ok(true);
    }

    let target = check(Progress::Receiving).await?;
    if matches!(target, UploadTarget::Finished) {
        return Ok(true);
    }

    let writing = Writing::start(&connection.uploads, subject)?;
    let root = Arc::clone(&connection.root);
    let complete = connection
        .operations
        .transfer(move || {
            let _writing = writing;
            target.receive(&root, step)
        })
        .await?;
    if complete {
        check(Progress::Complete).await?;
    }
    Ok(complete)
}

pub(crate) async fn upload_dataset(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<u64> {
    let peer = connection.admit(Route::DatasetUpload, peer).await?;
    let DatasetUpload {
        session,
        output,
        step,
    } = parse(
        &body(request, Route::DatasetUpload).await?,
        "invalid dataset upload",
    )?;
    let check = |step| {
        let check = DatasetCheck {
            session,
            output: output.clone(),
            step,
        };
        submit(connection, peer.clone(), check)
    };
    let root = Arc::clone(&connection.root);
    let key = output.key.clone();
    match step {
        DatasetStep::Piece { file, data } => {
            let most = check(DatasetChecked::Piece(file.clone())).await?;
            connection
                .operations
                .transfer(move || dataset::receive(&root, key.project, &file, &data, most))
                .await
        }
        DatasetStep::Publish => {
            check(DatasetChecked::Start).await?;
            let manifest = connection
                .operations
                .transfer(move || dataset::complete(&root, &key))
                .await?;
            check(DatasetChecked::Publish(manifest)).await?;
            Ok(0)
        }
    }
}
