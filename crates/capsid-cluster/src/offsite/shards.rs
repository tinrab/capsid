use std::collections::BTreeMap;

use capsid_core::{Category, ErrorReport as _, diagnostic};
use capsid_durable_storage::Version;
use capsid_error::{Error, Result};
use capsid_model::{
    NodeId,
    cluster::majority,
    durable::{DurableClass, Shard},
};
use capsid_offsite::{File, Files, Repository, Space};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};

use crate::offsite::{
    CONCURRENT_FILES,
    carriers::Carrier,
    catalog::{Catalog, ObjectCopy, ShardCopy},
    job::{Sending, Sent},
    refill::Filling,
    wire::{Answer, Ask, OpenedObject, ShardName},
    with_store,
};

pub(crate) type ShardCopies = BTreeMap<ShardName, ShardCopy>;

struct Copied {
    copy: ShardCopy,

    files: Vec<File>,
}

fn name(shard: &Shard) -> ShardName {
    ShardName {
        class: shard.class,
        index: shard.index,
    }
}

fn space(class: &DurableClass) -> Space {
    Space::Project(class.project)
}

// Reads what a backup has of every shard, for the next one to go on from.
pub(crate) async fn fetch(
    repository: &Repository,
    files: &Files,
    catalog: &Catalog,
) -> Result<ShardCopies> {
    let mut reading = Vec::new();
    for (class, shards) in &catalog.shards {
        for (index, digest) in shards {
            let shard = ShardName {
                class: *class,
                index: *index,
            };
            reading.push(async move {
                let file = files.get(Space::Cluster, digest).ok_or_else(|| {
                    Error::corrupt(format!(
                        "a backup doesn't have the list of shard {index} of durable class {class}"
                    ))
                })?;
                let copy: ShardCopy = serde_json::from_slice(&repository.read(file).await?)?;
                Ok((shard, copy))
            });
        }
    }

    stream::iter(reading)
        .buffer_unordered(CONCURRENT_FILES)
        .try_collect()
        .await
}

// Has the workers send the objects of durables that changed since the backup
// before. A shard that can't be read keeps the copy that this one had.
pub(crate) async fn send(
    sending: &Sending<'_>,
    sent: &mut Sent,
    catalog: &mut Catalog,
) -> Result<ShardCopies> {
    let stored = with_store(sending.authority, |store| Ok(store.stored_shards()?)).await?;
    let mut copying = Vec::new();
    for (class, shards) in &stored {
        for shard in shards {
            copying.push(async move {
                let copied = if shard.lost {
                    None
                } else {
                    copy(sending, class, shard).await
                };
                (class, shard, copied)
            });
        }
    }

    let mut copies = ShardCopies::new();
    let mut copying = stream::iter(copying).buffer_unordered(CONCURRENT_FILES);
    while let Some((class, shard, copied)) = copying.next().await {
        let fresh = copied.is_some();
        let copied = copied.or_else(|| before(sending, class, shard));
        if copied.is_none() || !fresh && !shard.lost {
            sent.lack(format!(
                "shard {} of durable class {}",
                shard.index, class.spec.name
            ));
        }

        let Some(Copied { copy, files }) = copied else {
            continue;
        };
        let listed = sending
            .repository
            .send_bytes(
                &sending.known.uploads,
                Space::Cluster,
                &serde_json::to_vec(&copy)?,
            )
            .await?;
        catalog
            .shards
            .entry(class.id)
            .or_default()
            .insert(shard.index, listed.digest.clone());
        sent.extend(files);
        sent.extend([listed]);
        copies.insert(name(shard), copy);
    }
    Ok(copies)
}

// What the backup before has of a shard, if the bucket still has all of it.
fn before(sending: &Sending<'_>, class: &DurableClass, shard: &Shard) -> Option<Copied> {
    let copy = sending.known.shards.get(&name(shard))?;
    let files = copy
        .objects
        .values()
        .map(|object| sending.there(space(class), &object.file))
        .collect::<Option<_>>()?;
    Some(Copied {
        copy: copy.clone(),
        files,
    })
}

async fn copy(sending: &Sending<'_>, class: &DurableClass, shard: &Shard) -> Option<Copied> {
    let failure = match copy_newest(sending, class, shard).await {
        Ok(copied) => return Some(copied),
        Err(error) => error,
    };
    diagnostic::warning!(
        "shard {} of durable class {} could not be read for the backup: {}",
        shard.index,
        class.id,
        failure.report()
    );
    None
}

// Copies the newest version of each object that a majority of the replicas
// knows of, which is at least the last one that was acknowledged.
async fn copy_newest(sending: &Sending<'_>, class: &DurableClass, shard: &Shard) -> Result<Copied> {
    let known = sending.known.shards.get(&name(shard));
    let mut copied = Copied {
        copy: ShardCopy::default(),
        files: Vec::new(),
    };
    for (object, newest) in newest(sending, shard).await? {
        let same = known
            .and_then(|known| known.objects.get(&object))
            .filter(|known| known.object.version == newest.version)
            .and_then(|known| Some((known, sending.there(space(class), &known.file)?)));
        let (copy, file) = match same {
            Some((known, file)) => (known.clone(), file),
            None => send_object(sending, class, shard, &object, &newest).await?,
        };
        copied.copy.objects.insert(object, copy);
        copied.files.push(file);
    }
    Ok(copied)
}

// The newest version of an object, and the workers that have it.
struct Newest {
    version: Version,

    holders: Vec<NodeId>,
}

async fn newest(sending: &Sending<'_>, shard: &Shard) -> Result<BTreeMap<String, Newest>> {
    // Until a move is done, only the replicas before it have every commit.
    let complete = if shard.previous.is_empty() {
        &shard.replicas
    } else {
        &shard.previous
    };
    let mut nodes = shard.replicas.clone();
    nodes.extend(&shard.previous);
    nodes.sort_unstable();
    nodes.dedup();
    let mut answered = 0;
    let mut failure = None;
    let mut newest: BTreeMap<String, Newest> = BTreeMap::new();
    for node in nodes {
        let versions = match list(sending, node, name(shard)).await {
            Ok(versions) => versions,
            Err(error) => {
                failure.get_or_insert(error);
                continue;
            }
        };
        answered += usize::from(complete.contains(&node));
        for (object, version) in versions {
            let known = newest.entry(object).or_insert_with(|| Newest {
                version,
                holders: Vec::new(),
            });
            if known.version < version {
                known.version = version;
                known.holders.clear();
            }

            if known.version == version {
                known.holders.push(node);
            }
        }
    }

    match failure {
        Some(error) if answered < majority(complete.len()) => Err(error),
        _ => Ok(newest),
    }
}

async fn list(
    sending: &Sending<'_>,
    node: NodeId,
    shard: ShardName,
) -> Result<BTreeMap<String, Version>> {
    let mut carrier = sending.carriers.to(node).await?;
    held(&mut carrier, shard).await
}

async fn held(carrier: &mut Carrier<'_>, shard: ShardName) -> Result<BTreeMap<String, Version>> {
    match carrier.ask(Ask::ListObjects { shard }).await? {
        Answer::Objects { versions } => Ok(versions),
        _ => Err(carrier.unexpected()),
    }
}

async fn send_object(
    sending: &Sending<'_>,
    class: &DurableClass,
    shard: &Shard,
    object: &str,
    newest: &Newest,
) -> Result<(ObjectCopy, File)> {
    let mut failure = None;
    for holder in &newest.holders {
        let sent = send_from(sending, class, shard, object, newest.version, *holder);
        match sent.await {
            Ok(sent) => return Ok(sent),
            Err(error) => failure = Some(error),
        }
    }
    Err(failure.unwrap_or_else(|| Error::internal("a version of a durable object has no holder")))
}

async fn send_from(
    sending: &Sending<'_>,
    class: &DurableClass,
    shard: &Shard,
    object: &str,
    version: Version,
    holder: NodeId,
) -> Result<(ObjectCopy, File)> {
    let mut carrier = sending.carriers.to(holder).await?;
    let ask = Ask::OpenObject {
        shard: name(shard),
        name: object.to_owned(),
    };
    let Answer::Object { opened } = carrier.ask(ask).await? else {
        return Err(carrier.unexpected());
    };
    // It may have changed again since.
    let OpenedObject { object, cut } = opened
        .filter(|opened| opened.object.version >= version)
        .ok_or_else(|| {
            Error::busy(format!(
                "worker {holder} no longer has durable object {object}"
            ))
        })?;
    let file = carrier.send(sending, space(class), cut).await?;
    let copy = ObjectCopy {
        object,
        file: file.digest.clone(),
    };
    Ok((copy, file))
}

// Fills a lost shard; not yet if it still waits for a worker.
pub(crate) async fn restore(
    filling: &Filling<'_>,
    class: &DurableClass,
    shard: &Shard,
) -> Result<bool> {
    let shards = filling.catalog.shards.get(&class.id);
    let Some(listed) = shards.and_then(|shards| shards.get(&shard.index)) else {
        return Ok(false);
    };
    let ShardName { class: id, index } = name(shard);
    if !shard.restoring {
        with_store(filling.authority, move |store| {
            Ok(store.restore_shard(id, index)?)
        })
        .await?;
        return Ok(false);
    }

    let Some(node) = shard.replicas.first().copied() else {
        return Ok(false);
    };
    let copy: ShardCopy = serde_json::from_slice(&filling.read(Space::Cluster, listed).await?)?;
    match write(filling, class, shard, node, &copy).await {
        // The worker may not have heard of the shard yet.
        Err(error) if matches!(error.category(), Category::Busy | Category::Conflict) => {
            return Ok(false);
        }
        written => written?,
    }

    with_store(filling.authority, move |store| {
        Ok(store.shard_restored(id, index, node)?)
    })
    .await?;
    Ok(true)
}

// Has worker `node` fetch what it lacks of a shard.
async fn write(
    filling: &Filling<'_>,
    class: &DurableClass,
    shard: &Shard,
    node: NodeId,
    copy: &ShardCopy,
) -> Result<()> {
    let mut carrier = filling.carriers.to(node).await?;
    let there = held(&mut carrier, name(shard)).await?;
    for (object, ObjectCopy { object: to, file }) in &copy.objects {
        if there.get(object).is_some_and(|there| *there >= to.version) {
            continue;
        }

        let file = filling.file(space(class), file)?;
        let mut offset = 0;
        for digest in file.pieces() {
            let ask = Ask::Fetch {
                offset,
                digest: digest.clone(),
                pass: filling.reader.repository().pass_to_get(file.space, digest),
            };
            let Answer::Held { bytes } = carrier.ask(ask).await? else {
                return Err(carrier.unexpected());
            };
            offset = bytes;
        }

        let install = Ask::InstallObject {
            shard: name(shard),
            name: object.clone(),
            object: to.clone(),
        };
        let Answer::Installed = carrier.ask(install).await? else {
            return Err(carrier.unexpected());
        };
    }
    Ok(())
}
