use std::{
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Client, Credentials, Server};
use capsid_error::{Error, Result};
use capsid_host::atomic_json;
use capsid_model::{
    access::{CreateTokenRequest, Created, DEFAULT_TOKEN_TTL_MS, Role, Token, Whoami},
    api::route,
};
use clap::Subcommand;

use crate::{cli::RequestArgs, output, project};

const MINUTE: Duration = Duration::from_secs(60);

const HOUR: Duration = Duration::from_secs(60 * 60);

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Subcommand)]
pub(crate) enum Command {
    // Creates a token for the selected project, or a cluster admin token.
    Create {
        name: String,

        #[arg(long, default_value = "member", conflicts_with = "cluster")]
        role: Role,

        #[arg(long)]
        cluster: bool,

        // Lifetime such as 30d, 12h, or 90m.
        #[arg(long, value_parser = parse_ttl)]
        ttl: Option<u64>,

        // Writes a credentials file for `capsid context add --credentials` or
        // CAPSID_CREDENTIALS instead of printing the token.
        #[arg(long)]
        credentials: Option<PathBuf>,

        // A controller's network API as NODE=HOST:PORT; by default the
        // credentials name the controller that answers.
        #[arg(long = "server", value_parser = parse_server, requires = "credentials")]
        servers: Vec<Server>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect {
        target: String,
    },

    Revoke {
        target: String,
    },
}

pub(crate) fn parse_ttl(value: &str) -> Result<u64> {
    let invalid =
        || Error::invalid("a lifetime is a number of days, hours, or minutes, such as 30d");
    let (number, unit) = value.split_at(value.len().saturating_sub(1));
    let number: u64 = number.parse().map_err(|_| invalid())?;
    let unit = match unit {
        "d" => DAY,
        "h" => HOUR,
        "m" => MINUTE,
        _ => return Err(invalid()),
    };
    u64::try_from(unit.as_millis())
        .ok()
        .and_then(|unit| unit.checked_mul(number))
        .ok_or_else(invalid)
}

fn parse_server(value: &str) -> Result<Server> {
    let (node, address) = value
        .split_once('=')
        .ok_or_else(|| Error::invalid("a server is NODE=HOST:PORT"))?;
    Ok(Server {
        node: node.parse()?,
        address: address.to_owned(),
    })
}

// The servers a credentials file names: the ones given, or the network API of
// the controller that answered.
async fn servers(client: &Client, given: Vec<Server>) -> Result<Vec<Server>> {
    if !given.is_empty() {
        return Ok(given);
    }

    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let servers: Vec<Server> = whoami
        .api_endpoints
        .into_iter()
        .map(|endpoint| Server {
            node: endpoint.node,
            address: endpoint.address,
        })
        .collect();
    let unspecified = servers.iter().any(|server| {
        server
            .address
            .parse::<SocketAddr>()
            .is_ok_and(|address| address.ip().is_unspecified())
    });
    if servers.is_empty() || unspecified {
        return Err(Error::invalid(
            "this controller has no reachable API address; name controllers with --server NODE=HOST:PORT",
        ));
    }
    Ok(servers)
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            role,
            cluster,
            ttl,
            credentials,
            servers: given,
            request,
        } => {
            let (project, role) = if cluster {
                (None, None)
            } else {
                (Some(project::current(client, None).await?), Some(role))
            };
            let request = CreateTokenRequest {
                request_id: request.announce("token", json),
                name,
                project,
                role,
                ttl_ms: ttl.unwrap_or(DEFAULT_TOKEN_TTL_MS),
            };
            let project = request.project.clone();
            let created: Created = client.post(route::TOKENS, &request).await?;
            if let Some(path) = credentials {
                let info: serde_json::Value = client.get(route::CLUSTER).await?;
                let ca = info
                    .get("ca_certificate")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| Error::invalid("this daemon belongs to no cluster"))?;
                Credentials::new(
                    ca.to_owned(),
                    servers(client, given).await?,
                    created.bearer.clone(),
                    project,
                )
                .write(&path)?;
                if !json {
                    eprintln!(
                        "token {} ({}) written to {}",
                        created.token.name,
                        created.token.id,
                        path.display()
                    );
                }

                output::describe(json, &created.token)?;
            } else if json {
                output::describe(json, &created)?;
            } else {
                eprintln!(
                    "token {} ({}); the secret below is shown only once",
                    created.token.name, created.token.id
                );
                writeln!(output::stdout(), "{}", created.bearer)?;
            }
        }
        Command::Ls => {
            let tokens: Vec<Token> = client.get(route::TOKENS).await?;
            output::describe(json, &tokens)?;
        }
        Command::Inspect { target } => {
            let token: Token = client.get(&route::token(target)).await?;
            output::describe(json, &token)?;
        }
        Command::Revoke { target } => {
            let token: Token = client
                .post(&route::token_revoke(target), &serde_json::json!({}))
                .await?;
            output::describe(json, &token)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn whoami(client: &Client, kept: Option<&Path>, json: bool) -> Result<ExitCode> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    if let Some(path) = kept
        && refresh_servers(path, &whoami)?
    {
        eprintln!("updated the context's controller endpoints");
    }

    output::describe(json, &whoami)?;
    Ok(ExitCode::SUCCESS)
}

// Rewrites the servers of kept credentials to the controllers' current API
// endpoints; returns whether they changed.
fn refresh_servers(path: &Path, whoami: &Whoami) -> Result<bool> {
    if whoami.api_endpoints.is_empty() {
        return Ok(false);
    }

    let mut credentials = Credentials::read(path)?;
    let servers: Vec<Server> = whoami
        .api_endpoints
        .iter()
        .map(|endpoint| Server {
            node: endpoint.node,
            address: endpoint.address.clone(),
        })
        .collect();
    if credentials.servers == servers {
        return Ok(false);
    }

    credentials.servers = servers;
    // Replaced whole, with the same owner-only mode the first copy has.
    atomic_json(path, &credentials)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt};

    use capsid_client::{Credentials, Server};
    use capsid_model::{
        NodeId,
        access::{ApiEndpoint, Principal, Whoami},
    };

    use crate::{testing::Result, token::refresh_servers};

    #[test]
    fn test_whoami_rewrites_kept_credentials_when_the_controllers_change() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("team.json");
        let old = Server {
            node: NodeId::new(),
            address: "192.0.2.10:7443".into(),
        };
        Credentials::new(
            "certificate".into(),
            vec![old],
            "capsid_secret".into(),
            None,
        )
        .write(&path)?;
        let endpoints = vec![
            ApiEndpoint {
                node: NodeId::new(),
                address: "192.0.2.11:7443".into(),
            },
            ApiEndpoint {
                node: NodeId::new(),
                address: "192.0.2.12:7443".into(),
            },
        ];
        let whoami = Whoami {
            principal: Principal::Root,
            project: None,
            role: None,
            cluster_admin: true,
            expires_at: None,
            controller: None,
            api_endpoints: endpoints.clone(),
        };
        assert!(refresh_servers(&path, &whoami)?);
        let kept = Credentials::read(&path)?;
        assert_eq!(kept.token, "capsid_secret");
        assert_eq!(
            kept.servers
                .iter()
                .map(|server| (server.node, server.address.as_str()))
                .collect::<Vec<_>>(),
            endpoints
                .iter()
                .map(|endpoint| (endpoint.node, endpoint.address.as_str()))
                .collect::<Vec<_>>()
        );
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        assert!(!refresh_servers(&path, &whoami)?);
        Ok(())
    }
}
