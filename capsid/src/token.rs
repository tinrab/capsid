use std::{
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Client, Credentials, Server};
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_host::atomic_json;
use capsid_model::{
    Name,
    access::{
        CreateTokenRequest, Created, DEFAULT_TOKEN_TTL_MS, MEMBER, ObjectTarget, Token, Whoami,
    },
    api::route,
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs, parse},
    output::{self, Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create a token that holds a role on an object: the selected project by default, or `cluster`, `project/NAME`, or `KIND/NAME`"
    )]
    Create {
        name: Name,

        #[arg(long, default_value = MEMBER, help = "The role the token holds")]
        role: Name,

        #[arg(long, help = "What the role is on; the selected project by default")]
        on: Option<ObjectTarget>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "Lifetime with a unit, such as 30d, 12h, or 90m"
        )]
        ttl: Option<Duration>,

        #[arg(
            long,
            help = "Write a credentials file for `capsid context add --credentials` or CAPSID_CREDENTIALS instead of printing the token"
        )]
        credentials: Option<PathBuf>,

        #[arg(long = "server", value_parser = parse_server, requires = "credentials", conflicts_with = "url", help = "A controller's network API as NODE=HOST:PORT; by default the credentials name every controller whose API address the cluster knows")]
        servers: Vec<Server>,

        #[arg(
            long,
            requires = "credentials",
            help = "The URL of the cluster's route to the API, such as https://capsid.example, which the credentials name instead of controllers"
        )]
        url: Option<String>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the tokens")]
    Ls,

    #[command(about = "Show a token")]
    Inspect(TargetArgs),

    #[command(about = "Revoke a token")]
    Revoke(TargetArgs),
}

pub(crate) fn parse_server(value: &str) -> Result<Server> {
    let (node, address) = parse::pair(value, "--server", "NODE=HOST:PORT")?;
    Ok(Server {
        node: node.parse()?,
        address: address.to_owned(),
    })
}

// The certificate of the CA that signs the controllers' API certificates.
pub(crate) async fn cluster_ca(client: &Client) -> Result<String> {
    let info: serde_json::Value = client.get(route::CLUSTER).await?;
    info.get("ca_certificate")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| Error::invalid("this daemon belongs to no cluster"))
}

fn api_servers(whoami: &Whoami) -> Vec<Server> {
    whoami
        .api_endpoints
        .iter()
        .map(|endpoint| Server {
            node: endpoint.node,
            address: endpoint.address.clone(),
        })
        .collect()
}

// The servers a credentials file names: the ones given, or the network API of
// every controller that recorded its address.
pub(crate) async fn servers(client: &Client, given: Vec<Server>) -> Result<Vec<Server>> {
    if !given.is_empty() {
        return Ok(given);
    }

    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let servers = api_servers(&whoami);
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

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            role,
            on,
            ttl,
            credentials,
            servers: given,
            url,
            request,
        } => {
            let request = CreateTokenRequest {
                request_id: request.announce("token creation", output),
                name,
                role,
                on,
                ttl_ms: ttl.map_or(DEFAULT_TOKEN_TTL_MS, millis),
            };
            let created: Created = client.post(route::TOKENS, &request).await?;
            let project = created.token.project_name.clone();
            if let Some(path) = credentials {
                let bearer = Some(created.bearer.clone());
                match url {
                    Some(url) => Credentials::at(url, bearer, project),
                    None => Credentials::new(
                        cluster_ca(client).await?,
                        servers(client, given).await?,
                        bearer,
                        project,
                    ),
                }
                .write(&path)?;
                output.progress(format_args!(
                    "token {} ({}) written to {}",
                    created.token.name,
                    created.token.id,
                    path.display()
                ));

                output.describe(&created.token)?;
            } else if output.json {
                output.describe(&created)?;
            } else {
                output.progress(format_args!(
                    "token {} ({}); the secret below is shown only once",
                    created.token.name, created.token.id
                ));
                writeln!(output::stdout(), "{}", created.bearer)?;
            }
        }
        Command::Ls => {
            let tokens: Vec<Token> = client.get(route::TOKENS).await?;
            let mut table = Table::new("NAME\tPROJECT\tEXPIRES\tID");
            for token in &tokens {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}",
                    token.name,
                    token.project_name.as_deref().unwrap_or("cluster"),
                    token.expires_at.timestamp(),
                    token.id
                ));
            }

            output.table(&tokens, table)?;
        }
        Command::Inspect(args) => {
            let token: Token = client.get(&route::token(&args.target)).await?;
            output.describe(&token)?;
        }
        Command::Revoke(args) => {
            let token: Token = client
                .post_empty(&route::token_revoke(&args.target))
                .await?;
            output.line(&token, &token.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn whoami(
    client: &Client,
    kept: Option<&Path>,
    output: Output,
) -> Result<ExitCode> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    if let Some(path) = kept
        && refresh_servers(path, &whoami)?
    {
        output.progress("updated the context's controller endpoints");
    }

    output.describe(&whoami)?;
    Ok(ExitCode::SUCCESS)
}

// Rewrites the servers of kept credentials to the controllers' current API
// endpoints; returns whether they changed.
fn refresh_servers(path: &Path, whoami: &Whoami) -> Result<bool> {
    if whoami.api_endpoints.is_empty() {
        return Ok(false);
    }

    let mut credentials = Credentials::read(path)?;
    // The route to the API names no controller.
    if credentials.url.is_some() {
        return Ok(false);
    }

    let servers = api_servers(whoami);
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
    use capsid_core::testing::Result;
    use capsid_model::{
        NodeId,
        access::{ApiEndpoint, Principal, Whoami},
    };

    use crate::token::refresh_servers;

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
            Some("capsid_secret".into()),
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
            roles: Vec::new(),
            groups: Vec::new(),
            expires_at: None,
            controller: None,
            api_endpoints: endpoints.clone(),
        };
        assert!(refresh_servers(&path, &whoami)?);
        let kept = Credentials::read(&path)?;
        assert_eq!(kept.token.as_deref(), Some("capsid_secret"));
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
