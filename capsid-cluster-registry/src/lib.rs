mod bindings;
mod certificates;
pub mod placement;
pub mod poll;
mod recovery;
pub mod relay;
mod sessions;
mod tokens;

use std::{iter, net::SocketAddr, num::NonZeroU64, path::Path, sync::Arc};

pub use bindings::authorize_peer;
use capsid_authority::{Authority, FIRST_MEMBER, ReplicatedConnection, registry_path};
use capsid_error::{Error, Result};
use capsid_host::{StateLayout, present};
use capsid_identity::{Identity, PeerDigest};
use capsid_model::{
    ClusterId, NodeId,
    access::ApiEndpoint,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
pub use certificates::authorize;
use rusqlite::{Connection, OptionalExtension, Params, params};
pub use sessions::check_epoch;

pub struct Registry {
    pub connection: ReplicatedConnection,
    pub identity: Arc<Identity>,
}

// The network API of each controller that serves one, in member order.
pub fn api_endpoints(connection: &Connection) -> Result<Vec<ApiEndpoint>> {
    let mut statement = connection
        .prepare("SELECT node, api FROM controllers WHERE api IS NOT NULL ORDER BY member")?;
    let endpoints = statement
        .query_map([], |row| {
            Ok(ApiEndpoint {
                node: row.get(0)?,
                address: row.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(endpoints)
}

pub fn controller_node(connection: &Connection, member: u64) -> Result<Option<NodeId>> {
    Ok(connection
        .query_row(
            "SELECT node FROM controllers WHERE member=?1",
            [member as i64],
            |row| row.get(0),
        )
        .optional()?)
}

pub fn controllers(connection: &Connection) -> Result<Vec<Endpoint>> {
    let mut statement = connection.prepare("SELECT address FROM controllers ORDER BY member")?;
    let addresses = statement
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    // The registry writes these addresses itself, so one that does not parse
    // is a damaged record rather than a peer to skip.
    addresses
        .iter()
        .map(|address| {
            let address: SocketAddr = address
                .parse()
                .map_err(|_| Error::internal("registry holds an invalid controller address"))?;
            Ok(Endpoint::try_from(address)?)
        })
        .collect()
}

pub fn controller_epoch(connection: &Connection) -> Result<u64> {
    let generation: i64 = connection.query_row(
        "SELECT generation FROM controller_epoch WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    Ok(u64::try_from(generation)?)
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
    maximum: u32,
    full: &'static str,
) -> Result<()> {
    let count: u32 = connection.query_row(sql, params, |r| r.get(0))?;
    if count >= maximum {
        return Err(Error::quota_exceeded(full));
    }
    Ok(())
}

impl Registry {
    pub fn initialize(authority: &Authority, identity: &Identity) -> Result<()> {
        let mut connection = ReplicatedConnection::open_registry(authority)?;
        let existing: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM identity WHERE id=1)",
            [],
            |r| r.get(0),
        )?;
        if !existing && !connection.leader() {
            // A joining controller receives the identity from the leader,
            // which needs this controller's listener running first.
            return Ok(());
        }

        if !existing {
            let tx = connection.write()?;
            tx.execute(
                "INSERT INTO identity VALUES(1,?1,?2)",
                params![
                    identity.info.id,
                    ContentDigest::of(identity.info.ca_certificate.as_bytes())
                ],
            )?;
            tx.execute("INSERT OR IGNORE INTO controller_epoch VALUES(1,0)", [])?;
            // The bootstrapping controller is the group's first member.
            tx.execute(
                "INSERT INTO nodes(id,role) VALUES(?1,'controller')",
                [identity.node],
            )?;
            tx.execute(
                "INSERT INTO controllers(member,node,address) VALUES(?1,?2,?3)",
                params![
                    FIRST_MEMBER as i64,
                    identity.node,
                    SocketAddr::from(identity.endpoint).to_string()
                ],
            )?;
            tx.commit()?;
        }
        Self::open(authority, identity.clone()).map(|_| ())
    }

    // Records where a controller serves the network API, so that clients
    // and followers can name it.
    pub fn record_api(&mut self, node: NodeId, api: SocketAddr) -> Result<()> {
        let tx = self.connection.write()?;
        let changed = tx.execute(
            "UPDATE controllers SET api=?2 WHERE node=?1",
            params![node, api.to_string()],
        )?;
        if changed == 0 {
            return Err(Error::not_found(
                "controller is not a member of this cluster",
            ));
        }

        tx.commit()?;
        Ok(())
    }

    pub fn initialized(root: &Path) -> Result<bool> {
        let path = registry_path(&root.controller_db());
        if !present(&path)? {
            return Ok(false);
        }

        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='identity')",
            [],
            |r| r.get(0),
        )?;
        Ok(exists
            && connection.query_row("SELECT EXISTS(SELECT 1 FROM identity)", [], |r| r.get(0))?)
    }

    pub fn open(authority: &Authority, identity: impl Into<Arc<Identity>>) -> Result<Self> {
        Self::open_existing(authority, identity)?.ok_or_else(|| {
            Error::internal("cluster registry is missing; restore accepted enrollment history")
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
        let Some((cluster, ca)) = connection
            .query_row("SELECT cluster,ca FROM identity WHERE id=1", [], |r| {
                Ok((r.get::<_, ClusterId>(0)?, r.get::<_, ContentDigest>(1)?))
            })
            .optional()?
        else {
            return Ok(None);
        };
        if cluster != identity.info.id
            || ca != ContentDigest::of(identity.info.ca_certificate.as_bytes())
        {
            return Err(Error::internal(
                "cluster registry and signing identity do not match",
            ));
        }
        Ok(Some(Self {
            connection,
            identity,
        }))
    }

    pub fn load(store: &ControllerStore, root: &Path) -> Result<Self> {
        Self::open(&store.authority(), Identity::load(root)?)
    }

    // `None` on a host where `capsid cluster init` has not run.
    pub fn load_if_initialized(store: &ControllerStore, root: &Path) -> Result<Option<Self>> {
        Identity::load_if_present(root)?
            .map(|identity| Self::open(&store.authority(), identity))
            .transpose()
    }

    pub fn controller_endpoints(&self) -> Result<Vec<Endpoint>> {
        let own = self.identity.endpoint;
        Ok(iter::once(own)
            .chain(
                controllers(&self.connection)?
                    .into_iter()
                    .filter(|endpoint| *endpoint != own),
            )
            .collect())
    }

    pub fn revoke(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        if tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node])? == 0 {
            return Err(Error::not_found("cluster node is unknown"));
        }
        Ok(tx.commit()?)
    }

    // Revokes a worker the operator declared lost; controllers leave through
    // their own removal, which keeps the consensus group's membership.
    pub fn forget(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        let role: Option<Role> = tx
            .query_row("SELECT role FROM nodes WHERE id=?1", [node], |r| r.get(0))
            .optional()?;
        match role {
            None => return Err(Error::not_found("cluster node is unknown")),
            Some(Role::Worker) => {}
            Some(_) => {
                return Err(Error::conflict(
                    "only a worker can be forgotten; remove a controller with its member ID",
                ));
            }
        }

        tx.execute(
            "UPDATE nodes SET revoked=1, forgotten=1 WHERE id=?1",
            [node],
        )?;
        // A forgotten worker never returns, so its proxy route would only
        // hold a place under the cluster's cap.
        tx.execute("DELETE FROM proxy_routes WHERE node=?1", [node])?;
        Ok(tx.commit()?)
    }

    pub fn remove_controller(&mut self, member: u64) -> Result<()> {
        let tx = self.connection.write()?;
        let member = i64::try_from(member)?;
        let node: Option<NodeId> = tx
            .query_row(
                "SELECT node FROM controllers WHERE member=?1",
                [member],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(node) = node {
            tx.execute("DELETE FROM controllers WHERE member=?1", [member])?;
            tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node])?;
        }
        Ok(tx.commit()?)
    }

    pub fn controller_revoked(&self, node: NodeId) -> Result<bool> {
        Ok(self
            .connection
            .query_row(
                "SELECT revoked FROM nodes WHERE id=?1 AND role='controller'",
                [node],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false))
    }
}

// An authenticated worker's call, with the registry and store it may change.
pub struct Worker<'a> {
    pub root: &'a Path,
    pub registry: &'a mut Registry,
    pub store: &'a mut ControllerStore,
    pub peer: &'a PeerDigest,
    pub epoch: NonZeroU64,
    pub now: Moment,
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
