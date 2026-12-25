use std::path::Path;

use capsid_authority::{Authority, FIRST_MEMBER, ReplicatedConnection, registry_path};
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_host::secret::{Context, SealingKey, Value};
use capsid_identity::{CertificateAuthority, ControlTransport, Identity, Info};
use capsid_model::{AuthorityEpoch, ClusterId, NodeId, time::UnixMillis, versions};
use rusqlite::{Connection, OpenFlags, params};
use zeroize::Zeroizing;

use crate::Registry;

const CLUSTER: &str = "SELECT cluster, ca FROM cluster_identity WHERE id = 1";

const INSERT_CLUSTER: &str =
    "INSERT INTO cluster_identity (id, cluster, ca, key, sealed) VALUES (1, ?1, ?2, ?3, ?4)";

const CA_KEY: &str = "SELECT key, sealed FROM cluster_identity WHERE id = 1";

const CA_KEY_SEALED: &str = "SELECT sealed FROM cluster_identity WHERE id = 1";

const SEAL_CA_KEY: &str = "UPDATE cluster_identity SET key = ?1, sealed = 1 WHERE id = 1";

const INSERT_EPOCH: &str = "INSERT OR IGNORE INTO controller_epoch (id, generation) VALUES (1, 0)";

const INSERT_FIRST_CONTROLLER_NODE: &str = "INSERT INTO nodes (id, role) VALUES (?1, 'controller')";

const INSERT_FIRST_CONTROLLER: &str =
    "INSERT INTO controllers (member, node, address) VALUES (?1, ?2, ?3)";

// Whether `?1` runs the only controller, which no other host can reach yet.
const NEVER_OPENED: &str = "
    SELECT EXISTS(SELECT 1 FROM controllers WHERE node = ?1 AND address IS NULL)
        AND (SELECT COUNT(*) FROM controllers) = 1";

// The cluster of a registry, which is empty until the leader's log reaches a
// controller that joins.
pub(crate) fn cluster(connection: &Connection) -> Result<Option<(ClusterId, String)>> {
    Ok(records::row(connection, CLUSTER, [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?)
}

// The CA of the cluster `info` from the registry of a controller that doesn't run,
// whose keyring `root` opens.
pub fn stored_ca(
    controller: &Path,
    info: &Info,
    epoch: AuthorityEpoch,
    root: &SealingKey,
) -> Result<CertificateAuthority> {
    let path = registry_path(controller);
    let registry = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    open_ca(&registry, info, epoch, || Ok(root.clone()))
}

fn open_ca(
    registry: &Connection,
    info: &Info,
    epoch: AuthorityEpoch,
    root: impl FnOnce() -> capsid_host::Result<SealingKey>,
) -> Result<CertificateAuthority> {
    let (key, sealed) = records::row(registry, CA_KEY, [], |row| {
        Ok((
            Zeroizing::new(row.get::<_, Vec<u8>>(0)?),
            row.get::<_, bool>(1)?,
        ))
    })?
    .ok_or_else(|| Error::busy("this controller doesn't have the cluster's registry yet"))?;
    let key = if sealed {
        root()?.open(Context::cluster_ca_key(epoch, info.id)?, &key)?
    } else {
        Value::new(key)
    };
    Ok(CertificateAuthority::open(info, key.expose())?)
}

fn seal(
    root: &SealingKey,
    epoch: AuthorityEpoch,
    cluster: ClusterId,
    authority: &CertificateAuthority,
) -> Result<Vec<u8>> {
    let context = Context::cluster_ca_key(epoch, cluster)?;
    Ok(root.seal(context, &authority.key())?)
}

impl Registry {
    // Creates the cluster whose only controller is `node`, or finds the one that
    // a start which was cut short created.
    pub fn found(authority: &Authority, node: NodeId, now: UnixMillis) -> Result<Identity> {
        let connection = ReplicatedConnection::open_registry(authority)?;
        let Some((id, ca_certificate)) = cluster(&connection)? else {
            let (identity, ca) = capsid_identity::bootstrap(node, None, now)?;
            Self::initialize(authority, &identity, &ca)?;
            return Ok(identity);
        };
        if !records::exists(&connection, NEVER_OPENED, [node])? {
            return Err(Error::conflict(
                "the cluster identity of this controller is missing; restore it before restarting the daemon",
            ));
        }
        Ok(Identity {
            info: Info {
                controllers: Vec::new(),
                schema_version: versions::STATE_RECORD,
                id,
                ca_certificate,
                libp2p: None,
                control_transport: ControlTransport::Tcp,
            },
            node,
            endpoint: None,
        })
    }

    // Writes the registry of a new cluster with its first controller.
    pub fn initialize(
        authority: &Authority,
        identity: &Identity,
        ca: &CertificateAuthority,
    ) -> Result<()> {
        let mut connection = ReplicatedConnection::open_registry(authority)?;
        let keyring = authority.keyring();
        let sealed = !keyring.is_sealed();
        let key = if sealed {
            seal(&keyring.root()?, connection.epoch(), identity.info.id, ca)?
        } else {
            ca.key().to_vec()
        };
        let tx = connection.write()?;
        records::execute(
            &tx,
            INSERT_CLUSTER,
            params![identity.info.id, identity.info.ca_certificate, key, sealed],
        )?;
        records::execute(&tx, INSERT_EPOCH, [])?;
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
        Ok(tx.commit()?)
    }

    // What signs certificates for the cluster's hosts, which a sealed keyring
    // keeps closed.
    pub fn certificate_authority(&self) -> Result<CertificateAuthority> {
        open_ca(
            &self.connection,
            &self.identity.info,
            self.connection.epoch(),
            || self.keyring.root(),
        )
    }

    pub fn ca_key_sealed(&self) -> Result<bool> {
        Ok(records::one(&self.connection, CA_KEY_SEALED, [])?)
    }

    // Seals the CA's key of a cluster that had no keyring when it was created.
    pub fn seal_ca_key(&mut self) -> Result<()> {
        let ca = self.certificate_authority()?;
        let envelope = seal(
            &self.keyring.root()?,
            self.connection.epoch(),
            self.identity.info.id,
            &ca,
        )?;
        let tx = self.connection.write()?;
        records::execute(&tx, SEAL_CA_KEY, [envelope])?;
        Ok(tx.commit()?)
    }
}
