use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use capsid_core::sync;
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_model::dataset::Missing;
use capsid_volume::backup as volume_backup;

use crate::{
    dispatch::{
        Artifact, BackupCheck, BackupChecked, BackupStep, BackupUpload, DatasetCheck,
        DatasetChecked, DatasetStep, DatasetUpload, Progress, Subject, Upload, UploadCheck,
        UploadTarget,
    },
    transport::routes::{Received, submit, worker},
};

// Files are read and written here, so the control loop only checks requests.
pub(crate) async fn artifact(received: Received<'_>) -> Result<Vec<u8>> {
    let connection = received.connection;
    let source = worker::<Artifact>(received).await?;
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

pub(crate) async fn upload(received: Received<'_>) -> Result<bool> {
    let connection = received.connection;
    let (peer, upload) = received.admit().await?;
    let Upload {
        session,
        subject,
        step,
    } = upload;
    let check = |progress| {
        let check = UploadCheck {
            session,
            subject,
            progress,
        };
        submit(connection, peer.clone(), check)
    };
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

pub(crate) async fn upload_dataset(received: Received<'_>) -> Result<u64> {
    let connection = received.connection;
    let (peer, upload) = received.admit().await?;
    let DatasetUpload {
        session,
        output,
        step,
    } = upload;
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

pub(crate) async fn upload_backup(received: Received<'_>) -> Result<Vec<Missing>> {
    let connection = received.connection;
    let (peer, upload) = received.admit().await?;
    let BackupUpload {
        session,
        backup,
        step,
    } = upload;
    let check = |step| {
        let check = BackupCheck {
            session,
            backup,
            step,
        };
        submit(connection, peer.clone(), check)
    };
    let Some(project) = check(BackupChecked::Receiving).await? else {
        return Ok(Vec::new());
    };
    let root = Arc::clone(&connection.root);
    let transfers = &connection.operations;
    match step {
        BackupStep::Ask { files } => {
            transfers
                .transfer(move || volume_backup::lacking(&root, project, files))
                .await
        }
        BackupStep::Piece { file, data } => {
            transfers
                .transfer(move || {
                    let next = volume_backup::receive(&root, project, file, &data)?;
                    Ok(next.into_iter().collect())
                })
                .await
        }
        BackupStep::Finish { manifest } => {
            let content = transfers
                .transfer(move || volume_backup::complete(&root, project, &manifest))
                .await?;
            check(BackupChecked::Finished(content)).await?;
            Ok(Vec::new())
        }
        BackupStep::Fail { reason } => {
            check(BackupChecked::Failed { reason }).await?;
            Ok(Vec::new())
        }
    }
}
