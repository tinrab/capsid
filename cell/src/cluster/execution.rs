//! Authenticated command polling and bounded immutable artifact acquisition.

use super::{
    dispatch::{Asset, CHUNK_BYTES, Image, Poll, Polled},
    sessions::Session,
    transport,
    worker::load_membership,
};
use crate::versions;
use crate::{
    domain::TransferId,
    storage::{ArtifactCache, ManifestSpec, WriterKind},
    store::WorkerJournal,
};
use axum::http::Method;
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

pub(super) struct Task {
    session: watch::Sender<Option<(Session, bool)>>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    error: Arc<Mutex<Option<String>>>,
}
impl Task {
    pub fn start(root: PathBuf) -> io::Result<Self> {
        ArtifactCache::configure(&root, None)?;
        let (session, mut current) = watch::channel(None);
        let (stop, mut stopping) = watch::channel(false);
        let error = Arc::new(Mutex::new(None));
        let saved = Arc::clone(&error);
        let task = tokio::spawn(async move {
            let mut downloads: tokio::task::JoinSet<io::Result<()>> = tokio::task::JoinSet::new();
            let mut active = None;
            let mut prefer_management = false;
            let mut download_error = None;
            loop {
                while let Some(result) = downloads.try_join_next() {
                    active = None;
                    download_error = match result {
                        Ok(Ok(())) => None,
                        Ok(Err(e)) => Some(e.to_string()),
                        Err(e) => Some(e.to_string()),
                    };
                }
                let selected = *current.borrow_and_update();
                if let Some((session, volumes)) = selected {
                    let result = tokio::select! {
                        _=stopping.changed()=>break,
                        _=current.changed()=>{cancel_downloads(&mut downloads).await;active=None;continue;},
                        result=poll(&root,session,active.is_none(),prefer_management,volumes)=>result,
                    };
                    let control_error = match result {
                        Ok(image) => {
                            if active.is_none()
                                && let Some(image) = image
                            {
                                active = Some((image.instance, image.management));
                                prefer_management = image.management.is_none();
                                let directory = root.clone();
                                downloads.spawn(async move {
                                    install(&directory, session, &image).await
                                });
                            }
                            None
                        }
                        Err(e) => Some(e.to_string()),
                    };
                    if let Some((id, management)) = active {
                        let wanted = WorkerJournal::open(&root.join("worker.db"))
                            .map_err(io::Error::other)
                            .and_then(|journal| wanted(&journal, id, management));
                        if !matches!(wanted, Ok(true)) {
                            cancel_downloads(&mut downloads).await;
                            active = None;
                            download_error = None;
                        }
                    }
                    if let Ok(mut slot) = saved.lock() {
                        let error: Option<String> = control_error
                            .or_else(|| download_error.clone())
                            .map(|e| e.chars().take(2048).collect());
                        if let Some(error) = &error
                            && *slot != Some(error.clone())
                        {
                            eprintln!("worker execution poll: {error}");
                        }
                        *slot = error;
                    }
                }
                tokio::select! {
                    _=stopping.changed()=>break,
                    _=current.changed()=>{cancel_downloads(&mut downloads).await;active=None;},
                    _=tokio::time::sleep(Duration::from_millis(200))=>{},
                }
            }
            cancel_downloads(&mut downloads).await;
        });
        Ok(Self {
            session,
            stop,
            task,
            error,
        })
    }
    pub fn update(&self, session: Option<(Session, bool)>) {
        self.session.send_if_modified(|old| {
            if *old == session {
                false
            } else {
                *old = session;
                true
            }
        });
    }
    pub fn error(&self) -> Option<String> {
        self.error.lock().ok().and_then(|v| v.clone())
    }
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
    }
}

async fn poll(
    root: &Path,
    session: Session,
    request_image: bool,
    prefer_management: bool,
    volumes: bool,
) -> io::Result<Option<Image>> {
    let mut journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    let observation = journal.execution_observations()?.into_iter().next();
    let application = if request_image {
        journal
            .execution_instances()?
            .into_iter()
            .find(|instance| {
                instance.desired == crate::domain::DesiredState::Running
                    && !root
                        .join("images")
                        .join(&instance.spec.image)
                        .join("prepared.json")
                        .is_file()
            })
            .map(|instance| instance.id)
    } else {
        None
    };
    let mut helper = None;
    if request_image {
        for intent in journal.management_intents()? {
            if intent.desired == crate::remote_management::Desired::Open
                && intent.runtime_image.as_ref().is_some_and(|image| {
                    !root
                        .join("images")
                        .join(image)
                        .join("prepared.json")
                        .is_file()
                })
                && wanted(&journal, intent.instance, Some(intent.id))?
            {
                helper = Some(intent.id);
                break;
            }
        }
    }
    let management_image = helper.filter(|_| prefer_management || application.is_none());
    let request = Poll {
        volumes: volumes.then(|| journal.volume_report()).transpose()?,
        management_image,
        history_version: Some(versions::CLUSTER),
        session,
        receipt: journal.execution_receipt()?,
        observation: observation.clone(),
        image: if management_image.is_some() {
            None
        } else {
            application
        },
    };
    let member = load_membership(root)?;
    let reply: Polled = transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        Method::POST,
        "/worker/v1/execution",
        &request,
    )
    .await?;
    if reply.session != session {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "execution reply belongs to another worker session",
        ));
    }
    if let Some(snapshot) = reply.volumes {
        journal.accept_volumes(session, &snapshot)?;
    }
    if let Some(networks) = reply.private_networks {
        let path = root.join("private-networks.json");
        if crate::host::read_json::<Vec<crate::private_network::Network>>(&path)
            .ok()
            .as_ref()
            != Some(&networks)
        {
            crate::host::atomic_json(&path, &networks)?;
        }
    }
    if let Some(ack) = reply.acknowledged {
        if !observation.as_ref().is_some_and(|o| {
            o.instance.id == ack.instance
                && o.instance.attempt == ack.attempt
                && o.sequence == ack.sequence
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "controller acknowledged a different execution observation",
            ));
        }
        journal.acknowledge_execution(ack.instance, ack.attempt, ack.sequence)?;
    }
    if let Some(delivery) = reply.delivery {
        if delivery.cluster != member.cluster.id
            || delivery.node != session.node
            || delivery.agent != session.agent
            || delivery.controller_epoch != session.controller_epoch
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "execution command belongs to another worker session",
            ));
        }
        journal.accept_execution(&delivery)?;
    }
    if let Some(image) = &reply.image {
        let expected = if let Some(id) = image.management {
            journal
                .management_intents()?
                .into_iter()
                .find(|intent| intent.id == id && intent.instance == image.instance)
                .and_then(|intent| intent.runtime_image)
        } else {
            Some(journal.execution_instance(image.instance)?.spec.image)
        };
        if expected.as_deref() != Some(image.id.as_str())
            || !wanted(&journal, image.instance, image.management)?
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "artifact reply is outside accepted worker image ownership",
            ));
        }
    }
    Ok(reply.image)
}

async fn cancel_downloads(downloads: &mut tokio::task::JoinSet<io::Result<()>>) {
    downloads.abort_all();
    while downloads.join_next().await.is_some() {}
}

async fn install(root: &Path, session: Session, image: &Image) -> io::Result<()> {
    let id = &image.id;
    let manifest = &image.manifest;
    let objects = crate::image::transfer_objects(id, manifest).map_err(io::Error::other)?;
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    // The agent uses a multi-thread executor. Keep blocking work inside this
    // task so cancellation joins the cache lease owner after publication ends.
    let writer = tokio::task::block_in_place(|| {
        cache.reserve(
            transfer,
            objects.clone(),
            Some(ManifestSpec {
                digest: format!("sha256:{id}").parse().map_err(io::Error::other)?,
                bytes: manifest.len() as u64,
            }),
            WriterKind::Transfer,
        )
    })?;
    for object in &objects {
        let existing = root.join("artifacts").join(object.digest.hex());
        let cached = tokio::task::block_in_place(|| -> io::Result<bool> {
            Ok(existing.is_file()
                && existing.metadata()?.len() == object.bytes
                && crate::image::checksum(&existing).map_err(io::Error::other)?
                    == object.digest.hex())
        })?;
        if cached {
            continue;
        }
        let mut staging =
            tokio::task::block_in_place(|| tempfile::NamedTempFile::new_in(writer.staging()?))?;
        let mut offset = 0;
        while offset < object.bytes {
            let member = load_membership(root)?;
            let request = Asset {
                management: image.management,
                session,
                instance: image.instance,
                image: id.clone(),
                digest: object.digest.hex().to_owned(),
                offset,
            };
            let bytes = transport::request_bytes(
                &member.cluster,
                Some((&member.certificate.certificate, &member.key)),
                Method::POST,
                "/worker/v1/artifact",
                &request,
            )
            .await?;
            let expected = (object.bytes - offset).min(CHUNK_BYTES as u64) as usize;
            if bytes.len() != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "artifact chunk length differs from its manifest",
                ));
            }
            tokio::task::block_in_place(|| staging.write_all(&bytes))?;
            offset += bytes.len() as u64;
        }
        tokio::task::block_in_place(|| -> io::Result<()> {
            staging.as_file().sync_all()?;
            writer.publish(object, staging.path())
        })?;
    }
    tokio::task::block_in_place(|| -> io::Result<()> {
        crate::image::import_manifest(root, id, manifest, &writer).map_err(io::Error::other)?;
        writer.finish()?;
        cache.lock()?.consume(transfer)?;
        Ok(())
    })
}

fn wanted(
    journal: &WorkerJournal,
    instance: crate::domain::InstanceId,
    management: Option<crate::domain::AttemptId>,
) -> io::Result<bool> {
    let Some(id) = management else {
        return Ok(
            journal.execution_instance(instance)?.desired == crate::domain::DesiredState::Running
        );
    };
    let Some(intent) = journal
        .management_intents()?
        .into_iter()
        .find(|intent| intent.id == id && intent.instance == instance)
    else {
        return Ok(false);
    };
    Ok(intent.desired == crate::remote_management::Desired::Open
        && crate::host::unix_millis()? < intent.expires_ms
        && journal
            .management_observations(instance)?
            .iter()
            .any(|observation| observation.id == id && !observation.state.terminated()))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn cached_image_verification_allows_heartbeats_on_a_single_executor_worker()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let image = tokio::task::block_in_place(|| -> io::Result<Image> {
            ArtifactCache::configure(root.path(), None)?;
            std::fs::create_dir_all(root.path().join("artifacts"))?;
            std::fs::create_dir_all(root.path().join("images"))?;
            let temporary = tempfile::NamedTempFile::new_in(root.path())?;
            temporary.as_file().set_len(16 * 1024 * 1024)?;
            let digest = crate::image::checksum(temporary.path()).map_err(io::Error::other)?;
            let artifact = root.path().join("artifacts").join(&digest);
            std::fs::rename(temporary.path(), &artifact)?;
            let object =
                serde_json::json!({"path":digest,"sha256":digest,"size_bytes":16*1024*1024});
            let manifest = serde_json::to_vec(&serde_json::json!({
                "schema_version":2,"architecture":"x86_64",
                "guest_protocol_version":cell_protocol::VERSION,"firecracker_version":"1.17.0",
                "kernel":object,"runtime":object,"application":object,
                "argv":["/bin/true"],"env":{},"process":cell_protocol::ProcessSettings::default()
            }))?;
            let id = crate::image::content_id(&manifest);
            let directory = root.path().join("images").join(&id);
            std::fs::create_dir(&directory)?;
            std::fs::hard_link(artifact, directory.join(&digest))?;
            std::fs::write(directory.join("prepared.json"), &manifest)?;
            Ok(Image {
                management: None,
                instance: crate::domain::InstanceId::new(),
                id,
                manifest,
            })
        })?;
        let ticks = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&ticks);
        let heartbeat = tokio::spawn(async move {
            loop {
                count.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        let directory = root.path().to_owned();
        let installation = tokio::spawn(async move {
            let before = ticks.load(Ordering::Relaxed);
            install(
                &directory,
                Session {
                    node: crate::domain::NodeId::new(),
                    agent: crate::domain::AgentTag {
                        id: crate::domain::AgentId::new(),
                        generation: std::num::NonZeroU64::MIN,
                    },
                    controller_epoch: std::num::NonZeroU64::MIN,
                },
                &image,
            )
            .await?;
            Ok::<_, io::Error>(ticks.load(Ordering::Relaxed) - before)
        });
        let progressed = installation.await?;
        heartbeat.abort();
        let _ = heartbeat.await;
        assert!(
            progressed? > 0,
            "image verification starved the heartbeat task"
        );
        Ok(())
    }
}
