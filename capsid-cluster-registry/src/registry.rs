use std::{collections::BTreeSet, net::SocketAddr, num::NonZeroU64, sync::Arc, time::Duration};

use capsid_authority::{Authority, FIRST_MEMBER, ReplicatedConnection, registry_path};
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{StateRoot, present};
use capsid_identity::{CERT_TTL, Identity, PeerDigest};
use capsid_model::{
    ClusterId, NodeId,
    access::ApiEndpoint,
    cluster::{Endpoint, Role, WorkerSession},
    time::UnixMillis,
};
use capsid_placement::node::Report;
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use rusqlite::{Connection, Params, params};
use serde::{Deserialize, Serialize};

use crate::marks::DELETE_MARKS;

// How long after its end a member's certificate can be renewed.
const RENEWAL_GRACE: Duration = Duration::from_hours(7 * 24);

const API_ENDPOINTS: &str =
    "SELECT node, api FROM controllers WHERE api IS NOT NULL ORDER BY member";

const CONTROLLER_BY_MEMBER: &str = "SELECT node FROM controllers WHERE member = ?1";

const CONTROLLER_ADDRESSES: &str =
    "SELECT address FROM controllers WHERE address IS NOT NULL ORDER BY member";

const CONTROLLER_EPOCH: &str = "SELECT generation FROM controller_epoch WHERE id = 1";

const IDENTITY_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM cluster_identity WHERE id = 1)";

const INSERT_IDENTITY: &str = "INSERT INTO cluster_identity (id, cluster, ca) VALUES (1, ?1, ?2)";

const INSERT_EPOCH: &str = "INSERT OR IGNORE INTO controller_epoch (id, generation) VALUES (1, 0)";

const INSERT_FIRST_CONTROLLER_NODE: &str = "INSERT INTO nodes (id, role) VALUES (?1, 'controller')";

const INSERT_FIRST_CONTROLLER: &str =
    "INSERT INTO controllers (member, node, address) VALUES (?1, ?2, ?3)";

const UPDATE_CONTROLLER_API: &str = "UPDATE controllers SET api = ?2 WHERE node = ?1";

const IDENTITY_TABLE_EXISTS: &str =
    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'cluster_identity')";

const ANY_IDENTITY: &str = "SELECT EXISTS(SELECT 1 FROM cluster_identity)";

const IDENTITY: &str = "SELECT cluster, ca FROM cluster_identity WHERE id = 1";

// A controller leaves through its own removal, which keeps the consensus
// group's membership.
const REVOKE_MEMBER: &str = "UPDATE nodes SET revoked_at = COALESCE(revoked_at, ?2)
    WHERE id = ?1 AND role <> 'controller'";

const REVOKE_CONTROLLER: &str =
    "UPDATE nodes SET revoked_at = ?2 WHERE id = ?1 AND role = 'controller'";

const FORGET_WORKER: &str = "UPDATE nodes SET revoked_at = COALESCE(revoked_at, ?2), forgotten = 1
        WHERE id = ?1 AND role = 'worker'";

const SET_CONTROLLER_ADDRESS: &str = "UPDATE controllers SET address = ?2 WHERE node = ?1";

const DELETE_PROXY_ROUTE_BY_NODE: &str = "DELETE FROM proxy_routes WHERE node = ?1";

const DELETE_CONTROLLER: &str = "DELETE FROM controllers WHERE member = ?1";

const CONTROLLER_REVOKED: &str =
    "SELECT revoked_at IS NOT NULL FROM nodes WHERE id = ?1 AND role = 'controller'";

const LIST_REVOKED: &str = "SELECT id, role FROM nodes WHERE revoked_at > ?1 ORDER BY id, role";

// A host that was cut off in one of its roles. The host of a removed
// controller may still be a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Revoked {
    pub node: NodeId,

    pub role: Role,
}

pub struct Registry {
    pub connection: ReplicatedConnection,

    pub identity: Arc<Identity>,
}

// The network API of each controller that serves one, in member order.
pub fn api_endpoints(connection: &Connection) -> Result<Vec<ApiEndpoint>> {
    Ok(records::rows(connection, API_ENDPOINTS, [], |row| {
        Ok(ApiEndpoint {
            node: row.get(0)?,
            address: row.get(1)?,
        })
    })?)
}

pub fn controller_node(connection: &Connection, member: u64) -> Result<Option<NodeId>> {
    Ok(records::value(connection, CONTROLLER_BY_MEMBER, [member])?)
}

pub fn controllers(connection: &Connection) -> Result<Vec<Endpoint>> {
    let addresses: Vec<String> = records::values(connection, CONTROLLER_ADDRESSES, [])?;
    // The registry writes these addresses itself, so one that does not parse
    // is a damaged record rather than a peer to skip.
    addresses
        .iter()
        .map(|address| {
            let address: SocketAddr = address.parse().map_err(|error| {
                Error::corrupt("registry holds an invalid controller address").with_source(error)
            })?;
            Ok(Endpoint::try_from(address)?)
        })
        .collect()
}

pub fn controller_epoch(connection: &Connection) -> Result<u64> {
    Ok(records::one(connection, CONTROLLER_EPOCH, [])?)
}

pub(crate) fn accepted_epoch(connection: &Connection) -> Result<NonZeroU64> {
    NonZeroU64::new(controller_epoch(connection)?)
        .ok_or_else(|| Error::busy("cluster listener has no accepted incarnation"))
}

// Fails with a quota error when the count `sql` returns has reached `maximum`.
pub fn ensure_capacity(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    maximum: u64,
    full: &'static str,
) -> Result<()> {
    if records::count(connection, sql, params)? >= maximum {
        return Err(Error::quota_exceeded(full));
    }
    Ok(())
}

impl Registry {
    pub fn initialize(authority: &Authority, identity: &Identity) -> Result<()> {
        let mut connection = ReplicatedConnection::open_registry(authority)?;
        let existing: bool = records::exists(&connection, IDENTITY_EXISTS, [])?;
        if !existing && !connection.leader() {
            // A joining controller receives the identity from the leader,
            // which needs this controller's listener running first.
            return Ok(());
        }

        if !existing {
            let tx = connection.write()?;
            records::execute(
                &tx,
                INSERT_IDENTITY,
                params![
                    identity.info.id,
                    ContentDigest::of(identity.info.ca_certificate.as_bytes())
                ],
            )?;
            records::execute(&tx, INSERT_EPOCH, [])?;
            // The bootstrapping controller is the group's first member.
            records::execute(&tx, INSERT_FIRST_CONTROLLER_NODE, [identity.node])?;
            records::execute(
                &tx,
                INSERT_FIRST_CONTROLLER,
                params![
                    FIRST_MEMBER,
                    identity.node,
                    identity.endpoint.map(|endpoint| endpoint.to_string())
                ],
            )?;
            tx.commit()?;
        }
        Self::open(authority, identity.clone()).map(|_| ())
    }

    // Records where other hosts reach this controller.
    pub fn set_endpoint(&mut self, endpoint: Endpoint) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            SET_CONTROLLER_ADDRESS,
            params![self.identity.node, endpoint.to_string()],
        )?;
        Ok(tx.commit()?)
    }

    // Records where a controller serves the network API, so that clients
    // and followers can name it, or that it doesn't.
    pub fn record_api(&mut self, node: NodeId, api: Option<SocketAddr>) -> Result<()> {
        let tx = self.connection.write()?;
        let changed = records::execute(
            &tx,
            UPDATE_CONTROLLER_API,
            params![node, api.map(|api| api.to_string())],
        )?;
        if changed == 0 {
            return Err(Error::not_found(
                "controller is not a member of this cluster",
            ));
        }

        Ok(tx.commit()?)
    }

    pub fn initialized(root: &StateRoot) -> Result<bool> {
        let path = registry_path(&root.controller_db());
        if !present(&path)? {
            return Ok(false);
        }

        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let exists: bool = records::exists(&connection, IDENTITY_TABLE_EXISTS, [])?;
        Ok(exists && records::exists(&connection, ANY_IDENTITY, [])?)
    }

    pub fn open(authority: &Authority, identity: impl Into<Arc<Identity>>) -> Result<Self> {
        Self::open_existing(authority, identity)?.ok_or_else(|| {
            Error::corrupt("cluster registry is missing; restore accepted enrollment history")
        })
    }

    // A joining controller has no registry identity until the leader's log
    // replicates it, so `None` is not an error for callers that run before.
    pub fn open_existing(
        authority: &Authority,
        identity: impl Into<Arc<Identity>>,
    ) -> Result<Option<Self>> {
        let identity = identity.into();
        let connection = ReplicatedConnection::open_registry(authority)?;
        let Some((cluster, ca)) = records::row(&connection, IDENTITY, [], |r| {
            Ok((r.get::<_, ClusterId>(0)?, r.get::<_, ContentDigest>(1)?))
        })?
        else {
            return Ok(None);
        };
        if cluster != identity.info.id
            || ca != ContentDigest::of(identity.info.ca_certificate.as_bytes())
        {
            return Err(Error::corrupt(
                "cluster registry and signing identity do not match",
            ));
        }
        Ok(Some(Self {
            connection,
            identity,
        }))
    }

    pub fn load(root: &StateRoot, store: &ControllerStore) -> Result<Self> {
        Self::open(&store.authority(), Identity::load(root)?)
    }

    // `None` until the daemon's first start creates the cluster.
    pub fn load_if_initialized(root: &StateRoot, store: &ControllerStore) -> Result<Option<Self>> {
        Identity::load_if_present(root)?
            .map(|identity| Self::open(&store.authority(), identity))
            .transpose()
    }

    pub(crate) fn certificate_ttl(&self) -> Duration {
        let root = StateRoot::new(self.connection.directory());
        fault::lifetime(&root, "certificate_ttl_ms", CERT_TTL)
    }

    pub(crate) fn renewal_grace(&self) -> Duration {
        let root = StateRoot::new(self.connection.directory());
        fault::lifetime(&root, "renewal_grace_ms", RENEWAL_GRACE)
    }

    pub fn controller_endpoints(&self) -> Result<Vec<Endpoint>> {
        let own = self.identity.endpoint;
        Ok(own
            .into_iter()
            .chain(
                controllers(&self.connection)?
                    .into_iter()
                    .filter(|endpoint| Some(*endpoint) != own),
            )
            .collect())
    }

    pub fn revoke(&mut self, node: NodeId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        if records::execute(&tx, REVOKE_MEMBER, params![node, now])? == 0 {
            return Err(Error::not_found("no worker or proxy has this node ID"));
        }

        tx.commit()?;
        self.connection.commits().routes_changed();
        Ok(())
    }

    // The nodes revoked so recently that a certificate of theirs may still be
    // in its time.
    pub fn list_revoked(&self, now: UnixMillis) -> Result<Vec<Revoked>> {
        Ok(records::rows(
            &self.connection,
            LIST_REVOKED,
            [now - CERT_TTL],
            |row| {
                Ok(Revoked {
                    node: row.get(0)?,
                    role: row.get(1)?,
                })
            },
        )?)
    }

    // Revokes a worker the operator declared lost.
    pub fn forget(&mut self, node: NodeId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        if records::execute(&tx, FORGET_WORKER, params![node, now])? == 0 {
            return Err(Error::not_found("no worker has this node ID"));
        }

        // A forgotten worker never returns, so its proxy route would only
        // hold a place under the cluster's cap.
        records::execute(&tx, DELETE_PROXY_ROUTE_BY_NODE, [node])?;
        records::execute(&tx, DELETE_MARKS, [node])?;
        tx.commit()?;
        self.connection.commits().routes_changed();
        Ok(())
    }

    pub fn remove_controller(&mut self, member: u64, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let node: Option<NodeId> = records::value(&tx, CONTROLLER_BY_MEMBER, [member])?;
        if let Some(node) = node {
            records::execute(&tx, DELETE_CONTROLLER, [member])?;
            records::execute(&tx, REVOKE_CONTROLLER, params![node, now])?;
        }

        tx.commit()?;
        self.connection.commits().routes_changed();
        Ok(())
    }

    pub fn controller_revoked(&self, node: NodeId) -> Result<bool> {
        Ok(records::value(&self.connection, CONTROLLER_REVOKED, [node])?.unwrap_or(false))
    }
}

// An authenticated worker's call, with the registry and store it may change.
pub struct Worker<'a> {
    pub root: &'a StateRoot,

    pub registry: &'a mut Registry,

    pub store: &'a mut ControllerStore,

    pub peer: &'a PeerDigest,

    pub epoch: NonZeroU64,

    pub now: Moment,
}

impl Worker<'_> {
    // Runs a call of the worker's `session`, if that still holds, with what the
    // worker last reported.
    pub fn execute<T>(
        self,
        session: WorkerSession,
        run: impl FnOnce(&mut ControllerStore, &Report) -> Result<T>,
    ) -> Result<T> {
        let Self {
            registry,
            store,
            peer,
            epoch,
            now,
            ..
        } = self;
        registry.with_execution(peer, session, epoch, now, |report| run(store, report))
    }

    // The same for a call that only an edge makes.
    pub fn execute_edge<T>(
        self,
        session: WorkerSession,
        run: impl FnOnce(&mut ControllerStore, &Report) -> Result<T>,
    ) -> Result<T> {
        let controllers = self.registry.controller_nodes()?;
        self.execute(session, |store, report| {
            check_edge(&controllers, store, session.node)?;
            run(store, report)
        })
    }
}

// The workers beside controllers may run an edge, and those an operator allowed.
pub fn check_edge(
    controllers: &BTreeSet<NodeId>,
    store: &ControllerStore,
    node: NodeId,
) -> Result<()> {
    if !controllers.contains(&node) && !store.list_edge_nodes()?.contains(&node) {
        return Err(Error::denied("the worker may not be an edge"));
    }
    Ok(())
}

// The time a registry check runs at: the wall clock dates certificates and
// bindings, and the milliseconds since boot date worker and relay liveness.
#[derive(Debug, Clone, Copy)]
pub struct Moment {
    pub wall: UnixMillis,

    pub boot_ms: u64,
}

impl Moment {
    pub fn now() -> Result<Self> {
        Ok(Self {
            wall: UnixMillis::now(),
            boot_ms: capsid_host::boot_time()?.ms,
        })
    }
}
