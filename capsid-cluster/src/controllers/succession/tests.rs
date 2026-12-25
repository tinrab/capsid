use capsid_authority::{snapshot_id, write_snapshot};
use capsid_cluster_registry::Registry;
use capsid_core::{files, testing::Result};
use capsid_model::versions;

use super::*;
use crate::testing::{Cluster, state_directory};

struct Saved {
    path: PathBuf,

    key: SealingKey,

    cluster: Cluster,
}

fn save(change: impl FnOnce(&mut Identity)) -> Result<Saved> {
    let cluster = Cluster::create()?;
    let mut identity = cluster.identity.clone();
    change(&mut identity);
    let mut backup = cluster.authority.backup()?;
    let header = SnapshotHeader {
        format: 0,
        id: snapshot_id(),
        cluster: identity.info.id,
        authority: backup.epoch,
        controller: identity.node,
        member: backup.member,
        index: backup.index,
        schema: versions::STORE_SCHEMA,
        created_at: UnixMillis::now(),
        data_key: Vec::new(),
        root_seal: Vec::new(),
    };
    let key = SealingKey::random()?;
    let path = cluster.path().join("snapshot");
    write_snapshot(
        &mut File::create(&path)?,
        header,
        &key,
        &serde_json::to_vec(&identity)?,
        &mut backup.file,
    )?;
    Ok(Saved { path, key, cluster })
}

impl Saved {
    fn restore(&self, root: &StateRoot) -> Result<Succeeded, Error> {
        self.restore_with(root, false, Options::default())
    }

    fn restore_with(
        &self,
        root: &StateRoot,
        replace: bool,
        options: Options,
    ) -> Result<Succeeded, Error> {
        let file = File::open(&self.path)?;
        Ok(restore(root, file, &self.key, replace, options)?.1)
    }
}

fn join(root: &StateRoot, info: &Info, role: Role) -> Result<NodeId> {
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    journal.join_cluster(
        info.id,
        &ContentDigest::of(info.ca_certificate.as_bytes()),
        role,
    )?;
    Ok(journal.node_id()?)
}

#[test]
fn test_a_snapshot_restores_as_the_node_of_the_host_it_is_on() -> Result {
    let saved = save(|_| {})?;
    let info = &saved.cluster.identity.info;

    // On an empty host, which gets a node of its own.
    let empty = state_directory()?;
    let root = StateRoot::new(empty.path());
    let restored = saved.restore(&root)?;
    assert_ne!(restored.node, saved.cluster.identity.node);
    assert_eq!(
        restored.node,
        WorkerJournal::open(&root.worker_db())?.node_id()?
    );
    assert_eq!(restored.replaced, None);
    let identity = Identity::load(&root)?;
    assert_eq!(identity.node, restored.node);
    assert_eq!(identity.info.id, info.id);
    assert_eq!(identity.info.controllers, info.controllers);

    // There is a controller now, which only `replace` moves aside.
    let refused = saved.restore(&root);
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("--replace")),
        "{refused:?}"
    );
    let again = saved.restore_with(
        &root,
        true,
        Options {
            endpoint: Some("10.0.0.9:7000".parse()?),
            ..Options::default()
        },
    )?;
    assert_eq!(again.node, restored.node);
    let kept = StateRoot::new(again.replaced.ok_or("nothing was moved aside")?);
    assert_eq!(Identity::load(&kept)?.node, identity.node);
    assert_eq!(
        Identity::load(&root)?.info.controllers,
        ["10.0.0.9:7000".parse()?]
    );

    // On the host of a worker of the cluster.
    let worker = state_directory()?;
    let root = StateRoot::new(worker.path());
    let node = join(&root, info, Role::Worker)?;
    assert_eq!(saved.restore(&root)?.node, node);
    Ok(())
}

#[test]
fn test_a_restore_refuses_the_host_of_another_cluster_and_of_a_proxy() -> Result {
    let saved = save(|_| {})?;
    let other = Cluster::create()?;
    for (info, role, message) in [
        (&other.identity.info, Role::Worker, "belongs to cluster"),
        (&saved.cluster.identity.info, Role::Proxy, "of a proxy"),
    ] {
        let directory = state_directory()?;
        let root = StateRoot::new(directory.path());
        join(&root, info, role)?;
        let refused = saved.restore(&root);
        assert!(
            matches!(&refused, Err(error) if error.to_string().contains(message)),
            "{refused:?}"
        );
        assert!(!present(&root.controller_db())?);
        assert!(!present(&root.cluster().identity())?);
    }
    Ok(())
}

#[test]
fn test_a_restore_over_libp2p_needs_the_old_peer_identity() -> Result {
    let peer = capsid_p2p::Identity::generate();
    let saved = save(|identity| identity.info.libp2p = Some(peer.peer_id()))?;
    let directory = state_directory()?;
    let root = StateRoot::new(directory.path());
    let refused = saved.restore(&root);
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("`peer/`")),
        "{refused:?}"
    );
    assert!(!present(&root.controller_db())?);

    files::private_directory(&root.peer())?;
    peer.persist_new(&root.peer())?;
    saved.restore(&root)?;
    Ok(())
}

#[test]
fn test_a_running_controller_is_neither_replaced_nor_rebuilt() -> Result {
    let saved = save(|_| {})?;
    let root = StateRoot::new(saved.cluster.path());
    let _running = lock(&root)?;
    assert!(saved.restore_with(&root, true, Options::default()).is_err());
    assert!(rebuild(&root, Options::default()).is_err());
    assert!(survivor(&root).is_err());
    let registry = Registry::open(&saved.cluster.authority, saved.cluster.identity.clone())?;
    assert_eq!(registry.controller_endpoints()?.len(), 1);
    Ok(())
}
