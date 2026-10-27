//! Small durable ownership registry. Live streams and browser sessions are ephemeral.

use super::{Credential, Register, Status, VERSION, VisitorCredential, denied, digest, invalid};
use rusqlite::{Connection, OptionalExtension as _, params};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _},
    path::Path,
    time::Duration,
};
use uuid::Uuid;

pub(super) struct Record {
    pub status: Status,
    pub visitor_hash: String,
}
pub(super) struct Registry(Connection);

impl Registry {
    pub fn open(root: &Path) -> io::Result<Self> {
        match fs::DirBuilder::new().mode(0o700).create(root) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let meta = fs::symlink_metadata(root)?;
        if !meta.is_dir()
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.mode() & 0o077 != 0
        {
            return Err(invalid(
                "tunnel state directory must be owned, private, and not a symlink",
            ));
        }
        let path = root.join("tunnels.db");
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(file) => file.sync_all()?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file()
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.mode() & 0o077 != 0
        {
            return Err(invalid(
                "tunnel registry must be an owned private regular file",
            ));
        }
        let mut connection = Connection::open(&path).map_err(io::Error::other)?;
        connection
            .busy_timeout(Duration::from_secs(2))
            .map_err(io::Error::other)?;
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(io::Error::other)?;
        let version: u32 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(io::Error::other)?;
        if version == VERSION {
            return Ok(Self(connection));
        }
        if version != 0 {
            return Err(invalid("unsupported standalone tunnel registry version"));
        }
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(io::Error::other)?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let version: u32 = transaction
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(io::Error::other)?;
        match version {
            0 => transaction.execute_batch("CREATE TABLE routes(id TEXT PRIMARY KEY, hostname TEXT NOT NULL UNIQUE, connector TEXT NOT NULL UNIQUE, visitor TEXT NOT NULL, record TEXT NOT NULL);
                CREATE TABLE incarnations(route TEXT NOT NULL, incarnation TEXT NOT NULL, PRIMARY KEY(route,incarnation));
                CREATE TABLE current_connectors(route TEXT PRIMARY KEY, incarnation TEXT NOT NULL);
                PRAGMA user_version=1;").map_err(io::Error::other)?,
            VERSION => {},
            _ => return Err(invalid("unsupported standalone tunnel registry version")),
        }
        transaction.commit().map_err(io::Error::other)?;
        File::open(root)?.sync_all()?;
        Ok(Self(connection))
    }

    pub fn issue(&self, credential: &Credential, visitor: &VisitorCredential) -> io::Result<()> {
        let status = Status {
            id: credential.id,
            owner: credential.owner.clone(),
            name: None,
            hostname: credential.hostname.clone(),
            endpoint: String::new(),
            destination: None,
            public: false,
            enabled: true,
            revoked: false,
            connected: false,
            active_streams: 0,
            bytes_to_upstream: 0,
            bytes_from_upstream: 0,
            last_error: None,
        };
        self.0
            .execute(
                "INSERT INTO routes VALUES(?1,?2,?3,?4,?5)",
                params![
                    credential.id.to_string(),
                    credential.hostname,
                    digest(&credential.token),
                    digest(&visitor.access),
                    serde_json::to_string(&status).map_err(io::Error::other)?
                ],
            )
            .map_err(|error| match error {
                rusqlite::Error::SqliteFailure(ref code, _)
                    if code.code == rusqlite::ErrorCode::ConstraintViolation =>
                {
                    io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "hostname already has an owner",
                    )
                }
                _ => io::Error::other(error),
            })?;
        Ok(())
    }

    pub fn authenticate(&self, token: &str) -> io::Result<Record> {
        if token.len() != 64 {
            return Err(denied());
        }
        let record = self
            .0
            .query_row(
                "SELECT record,visitor FROM routes WHERE connector=?1",
                [digest(token)],
                decode,
            )
            .optional()
            .map_err(io::Error::other)?
            .ok_or_else(denied)?;
        if record.status.revoked {
            return Err(denied());
        }
        Ok(record)
    }
    pub fn hostname(&self, host: &str) -> io::Result<Option<Record>> {
        self.0
            .query_row(
                "SELECT record,visitor FROM routes WHERE hostname=?1",
                [host],
                decode,
            )
            .optional()
            .map_err(io::Error::other)
    }
    pub fn get(&self, id: Uuid) -> io::Result<Record> {
        self.0
            .query_row(
                "SELECT record,visitor FROM routes WHERE id=?1",
                [id.to_string()],
                decode,
            )
            .optional()
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "tunnel not found"))
    }
    pub fn register(&mut self, token: &str, request: &Register) -> io::Result<Status> {
        if request.version != VERSION {
            return Err(invalid("unsupported tunnel registration version"));
        }
        request.target.validate()?;
        if request.name.as_ref().is_some_and(|name| {
            name.is_empty() || name.len() > 128 || name.chars().any(char::is_control)
        }) {
            return Err(invalid("tunnel name must be 1..128 printable characters"));
        }
        let transaction = self
            .0
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut record = transaction
            .query_row(
                "SELECT record,visitor FROM routes WHERE connector=?1",
                [digest(token)],
                decode,
            )
            .optional()
            .map_err(io::Error::other)?
            .ok_or_else(denied)?;
        if record.status.revoked {
            return Err(denied());
        }
        if !record.status.enabled {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "tunnel is stopped",
            ));
        }
        if record.status.destination.as_ref().is_some_and(|target| {
            target != &request.target
                || record.status.public != request.public
                || record.status.name != request.name
        }) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "route destination or access mode conflicts with its registered owner",
            ));
        }
        let route = record.status.id.to_string();
        let incarnation = request.incarnation.to_string();
        let current: Option<String> = transaction
            .query_row(
                "SELECT incarnation FROM current_connectors WHERE route=?1",
                [&route],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        if current.as_deref() != Some(incarnation.as_str()) {
            let retired: bool = transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM incarnations WHERE route=?1 AND incarnation=?2)",
                    params![route, incarnation],
                    |row| row.get(0),
                )
                .map_err(io::Error::other)?;
            if retired {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "connector session was superseded",
                ));
            }
            transaction
                .execute(
                    "INSERT INTO incarnations VALUES(?1,?2)",
                    params![route, incarnation],
                )
                .map_err(io::Error::other)?;
            transaction.execute("INSERT INTO current_connectors VALUES(?1,?2) ON CONFLICT(route) DO UPDATE SET incarnation=excluded.incarnation", params![route, incarnation]).map_err(io::Error::other)?;
        }
        record.status.destination = Some(request.target.clone());
        record.status.public = request.public;
        record.status.name.clone_from(&request.name);
        transaction
            .execute(
                "UPDATE routes SET record=?1 WHERE id=?2",
                params![
                    serde_json::to_string(&record.status).map_err(io::Error::other)?,
                    record.status.id.to_string()
                ],
            )
            .map_err(io::Error::other)?;
        transaction.commit().map_err(io::Error::other)?;
        Ok(record.status)
    }

    pub fn accepts_incarnation(&self, id: Uuid, incarnation: Uuid) -> io::Result<()> {
        let record = self.get(id)?;
        if !record.status.enabled || record.status.revoked {
            return Err(denied());
        }
        let current: String = self
            .0
            .query_row(
                "SELECT incarnation FROM current_connectors WHERE route=?1",
                [id.to_string()],
                |row| row.get(0),
            )
            .map_err(io::Error::other)?;
        if current != incarnation.to_string() {
            return Err(denied());
        }
        Ok(())
    }
    pub fn stop(&mut self, token: &str) -> io::Result<Status> {
        let transaction = self
            .0
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut record = transaction
            .query_row(
                "SELECT record,visitor FROM routes WHERE connector=?1",
                [digest(token)],
                decode,
            )
            .optional()
            .map_err(io::Error::other)?
            .ok_or_else(denied)?;
        if record.status.revoked {
            return Err(denied());
        }
        record.status.enabled = false;
        transaction
            .execute(
                "UPDATE routes SET record=?1 WHERE id=?2",
                params![
                    serde_json::to_string(&record.status).map_err(io::Error::other)?,
                    record.status.id.to_string()
                ],
            )
            .map_err(io::Error::other)?;
        transaction.commit().map_err(io::Error::other)?;
        Ok(record.status)
    }
    pub fn revoke(&mut self, id: Uuid) -> io::Result<()> {
        let transaction = self
            .0
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut record = transaction
            .query_row(
                "SELECT record,visitor FROM routes WHERE id=?1",
                [id.to_string()],
                decode,
            )
            .optional()
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "tunnel not found"))?;
        record.status.revoked = true;
        record.status.enabled = false;
        transaction
            .execute(
                "UPDATE routes SET record=?1 WHERE id=?2",
                params![
                    serde_json::to_string(&record.status).map_err(io::Error::other)?,
                    id.to_string()
                ],
            )
            .map_err(io::Error::other)?;
        transaction.commit().map_err(io::Error::other)?;
        Ok(())
    }
}

fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Record> {
    let text: String = row.get(0)?;
    let status = serde_json::from_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(Record {
        status,
        visitor_hash: row.get(1)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tunnel::{Register, Target};

    #[test]
    fn route_binding_and_superseded_connector_survive_restart() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("relay");
        let (credential, _visitor) = crate::tunnel::issue(&root, "alice", "app.example.test")?;
        let (other, _) = crate::tunnel::issue(&root, "bob", "other.example.test")?;
        let mut registry = Registry::open(&root)?;
        let mut first = Register {
            version: VERSION,
            incarnation: Uuid::new_v4(),
            target: Target::Local {
                address: "127.0.0.1:80".into(),
            },
            public: false,
            name: None,
        };
        let registered = registry.register(&credential.token, &first)?;
        assert_eq!(registered.owner, "alice");
        assert_ne!(
            registry.authenticate(&other.token)?.status.id,
            registered.id
        );
        let old_incarnation = first.incarnation;
        first.incarnation = Uuid::new_v4();
        registry.register(&credential.token, &first)?;
        drop(registry);
        let mut registry = Registry::open(&root)?;
        first.incarnation = old_incarnation;
        assert_eq!(
            registry
                .register(&credential.token, &first)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::PermissionDenied)
        );
        first.incarnation = Uuid::new_v4();
        first.target = Target::Local {
            address: "127.0.0.1:9999".into(),
        };
        assert_eq!(
            registry
                .register(&credential.token, &first)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::AlreadyExists)
        );
        first.target = registered
            .destination
            .ok_or_else(|| invalid("missing registered destination"))?;
        registry.stop(&credential.token)?;
        assert_eq!(
            registry
                .register(&credential.token, &first)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::PermissionDenied)
        );
        registry.revoke(credential.id)?;
        assert_eq!(
            registry
                .authenticate(&credential.token)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }
}
