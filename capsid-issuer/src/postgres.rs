use std::net::SocketAddr;

use capsid_model::time::UnixMillis;
use futures_util::future;
use jiff::Timestamp;
use tokio::net::TcpStream;
use tokio_postgres::{Client, Config, NoTls};
use zeroize::Zeroizing;

use crate::{Error, Result};

// The role an issuer acts as, at an address the controller already checked.
pub struct Admin {
    pub address: SocketAddr,

    pub user: String,

    pub password: Zeroizing<String>,

    pub database: String,
}

pub enum Operation {
    // Creates the role, or resets it to the same password and expiry when an
    // earlier try already created it.
    Issue {
        username: String,

        password: Zeroizing<String>,

        roles: Vec<String>,

        valid_until: UnixMillis,
    },

    Renew {
        username: String,

        valid_until: UnixMillis,
    },

    // Ends the role's sessions and drops it; a role already gone is revoked.
    Revoke {
        username: String,
    },
}

pub async fn execute(admin: &Admin, operation: &Operation) -> Result<()> {
    let stream = TcpStream::connect(admin.address)
        .await
        .map_err(Error::Connect)?;
    let mut config = Config::new();
    config
        .user(&admin.user)
        .password(admin.password.as_bytes())
        .dbname(&admin.database)
        .application_name("capsid");
    let (client, connection) = config
        .connect_raw(stream, NoTls)
        .await
        .map_err(Error::Postgres)?;
    // The connection runs until the client is dropped.
    let work = async move { run(&client, operation).await };
    let (result, _) = future::join(work, connection).await;
    result
}

async fn run(client: &Client, operation: &Operation) -> Result<()> {
    match operation {
        Operation::Issue {
            username,
            password,
            roles,
            valid_until,
        } => {
            // The database stores and sees only a SCRAM verifier.
            let verifier = postgres_protocol::password::scram_sha_256(password.as_bytes());
            let statement = if exists(client, username).await? {
                alter_role(username, &verifier, *valid_until)?
            } else {
                create_role(username, &verifier, roles, *valid_until)?
            };
            batch(client, &statement).await?;
            if !roles.is_empty() {
                batch(client, &grant(username, roles)).await?;
            }
            Ok(())
        }
        Operation::Renew {
            username,
            valid_until,
        } => batch(client, &renew(username, *valid_until)?).await,
        Operation::Revoke { username } => {
            if !exists(client, username).await? {
                return Ok(());
            }

            batch(
                client,
                &format!("ALTER ROLE {} NOLOGIN", quote_ident(username)),
            )
            .await?;
            // Ending sessions and dropping owned objects need more than
            // CREATEROLE on some servers; the role is dropped either way.
            let _ = client
                .execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1",
                    &[username],
                )
                .await;
            let _ = batch(client, &format!("DROP OWNED BY {}", quote_ident(username))).await;
            batch(
                client,
                &format!("DROP ROLE IF EXISTS {}", quote_ident(username)),
            )
            .await
        }
    }
}

async fn exists(client: &Client, username: &str) -> Result<bool> {
    let rows = client
        .query("SELECT 1 FROM pg_roles WHERE rolname = $1", &[&username])
        .await
        .map_err(Error::Postgres)?;
    Ok(!rows.is_empty())
}

async fn batch(client: &Client, statement: &str) -> Result<()> {
    client
        .batch_execute(statement)
        .await
        .map_err(Error::Postgres)
}

fn create_role(
    username: &str,
    verifier: &str,
    roles: &[String],
    valid_until: UnixMillis,
) -> Result<String> {
    let mut statement = format!(
        "CREATE ROLE {} LOGIN PASSWORD {} VALID UNTIL {}",
        quote_ident(username),
        quote_literal(verifier)?,
        quote_literal(&timestamp(valid_until)?)?
    );
    if !roles.is_empty() {
        statement.push_str(" IN ROLE ");
        statement.push_str(&identifiers(roles));
    }
    Ok(statement)
}

fn alter_role(username: &str, verifier: &str, valid_until: UnixMillis) -> Result<String> {
    Ok(format!(
        "ALTER ROLE {} LOGIN PASSWORD {} VALID UNTIL {}",
        quote_ident(username),
        quote_literal(verifier)?,
        quote_literal(&timestamp(valid_until)?)?
    ))
}

fn grant(username: &str, roles: &[String]) -> String {
    format!("GRANT {} TO {}", identifiers(roles), quote_ident(username))
}

fn renew(username: &str, valid_until: UnixMillis) -> Result<String> {
    Ok(format!(
        "ALTER ROLE {} VALID UNTIL {}",
        quote_ident(username),
        quote_literal(&timestamp(valid_until)?)?
    ))
}

fn identifiers(names: &[String]) -> String {
    names
        .iter()
        .map(|name| quote_ident(name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

// Statements that create or change roles take no bound parameters, so their
// values are written as literals.
fn quote_literal(value: &str) -> Result<String> {
    if value.contains(['\\', '\0']) {
        return Err(Error::Invalid(
            "a PostgreSQL literal here holds no backslash or NUL",
        ));
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}

fn timestamp(at: UnixMillis) -> Result<String> {
    let ms = i64::try_from(at.as_ms()).map_err(|_| Error::Invalid("expiry is out of range"))?;
    let at =
        Timestamp::from_millisecond(ms).map_err(|_| Error::Invalid("expiry is out of range"))?;
    Ok(at.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statements_quote_names_and_values() -> Result<()> {
        let valid_until = UnixMillis::from_ms(1_800_000_000_000);
        assert_eq!(
            create_role(
                "capsid_ab",
                "SCRAM-SHA-256$4096:c2FsdA==$a:b",
                &["readers".to_owned(), "odd\"name".to_owned()],
                valid_until
            )?,
            "CREATE ROLE \"capsid_ab\" LOGIN PASSWORD 'SCRAM-SHA-256$4096:c2FsdA==$a:b' \
             VALID UNTIL '2027-01-15T08:00:00Z' IN ROLE \"readers\", \"odd\"\"name\""
        );
        assert_eq!(
            renew("capsid_ab", valid_until)?,
            "ALTER ROLE \"capsid_ab\" VALID UNTIL '2027-01-15T08:00:00Z'"
        );
        assert_eq!(
            grant("capsid_ab", &["readers".to_owned()]),
            "GRANT \"readers\" TO \"capsid_ab\""
        );
        assert_eq!(quote_literal("it's")?, "'it''s'");
        assert!(quote_literal("a\\b").is_err());
        Ok(())
    }
}
