use std::net::SocketAddr;

use capsid_model::time::UnixMillis;
use futures_util::future;
use postgres_protocol::password;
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
            let verifier = password::scram_sha_256(password.as_bytes());
            let verb = if exists(client, username).await? {
                "ALTER"
            } else {
                "CREATE"
            };
            batch(client, &login(verb, username, &verifier, *valid_until)?).await?;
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

// `verb` is CREATE for a new role and ALTER for one an earlier try made.
fn login(verb: &str, username: &str, verifier: &str, valid_until: UnixMillis) -> Result<String> {
    Ok(format!(
        "{verb} ROLE {} LOGIN PASSWORD {} VALID UNTIL {}",
        quote_ident(username),
        quote_literal(verifier)?,
        quote_literal(&valid_until.timestamp())?
    ))
}

fn grant(username: &str, roles: &[String]) -> String {
    let roles: Vec<String> = roles.iter().map(|role| quote_ident(role)).collect();
    format!("GRANT {} TO {}", roles.join(", "), quote_ident(username))
}

fn renew(username: &str, valid_until: UnixMillis) -> Result<String> {
    Ok(format!(
        "ALTER ROLE {} VALID UNTIL {}",
        quote_ident(username),
        quote_literal(&valid_until.timestamp())?
    ))
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

// Statements that create or change roles take no bound parameters, so their
// values are written as literals.
fn quote_literal(value: &str) -> Result<String> {
    if value.contains(['\\', '\0']) {
        return Err(Error::invalid(
            "a PostgreSQL literal here holds no backslash or NUL",
        ));
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statements_quote_names_and_values() -> Result<()> {
        let valid_until = UnixMillis::from_ms(1_800_000_000_000);
        assert_eq!(
            login(
                "CREATE",
                "capsid_ab",
                "SCRAM-SHA-256$4096:c2FsdA==$a:b",
                valid_until
            )?,
            "CREATE ROLE \"capsid_ab\" LOGIN PASSWORD 'SCRAM-SHA-256$4096:c2FsdA==$a:b' \
             VALID UNTIL '2027-01-15T08:00:00Z'"
        );
        assert_eq!(
            renew("capsid_ab", valid_until)?,
            "ALTER ROLE \"capsid_ab\" VALID UNTIL '2027-01-15T08:00:00Z'"
        );
        assert_eq!(
            grant("capsid_ab", &["readers".to_owned(), "odd\"name".to_owned()]),
            "GRANT \"readers\", \"odd\"\"name\" TO \"capsid_ab\""
        );
        assert_eq!(quote_literal("it's")?, "'it''s'");
        assert!(quote_literal("a\\b").is_err());
        Ok(())
    }
}
