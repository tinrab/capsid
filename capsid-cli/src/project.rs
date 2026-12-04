use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid::error::{Error, Result};
use capsid_client::{Client, Credentials, Server};
use capsid_model::{
    ProjectId,
    access::{CreateTokenRequest, Created, DEFAULT_TOKEN_TTL_MS, Role, Token, TokenId, Whoami},
    activity::Entry,
    api::route,
    cluster::Labels,
    project::{
        CreateRequest, EgressMode, Inspection, Limit, PortRange, Project, Quota, RuntimeChoice,
        UpdateRequest, parse_mib,
    },
    time::UnixMillis,
};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::{cli::RequestArgs, daemon, output};

#[derive(Args, Default)]
pub(crate) struct QuotaArgs {
    #[arg(long)]
    vcpus: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    memory: Option<u64>,

    #[arg(long)]
    gpus: Option<u64>,

    #[arg(long)]
    instances: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    disk: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    snapshots: Option<u64>,

    #[arg(long)]
    sessions: Option<u64>,
}

impl QuotaArgs {
    fn limits(&self) -> Vec<(Limit, u64)> {
        [
            (Limit::Vcpus, self.vcpus),
            (Limit::MemoryMib, self.memory),
            (Limit::Gpus, self.gpus),
            (Limit::Instances, self.instances),
            (Limit::DiskMib, self.disk),
            (Limit::SnapshotMib, self.snapshots),
            (Limit::Sessions, self.sessions),
        ]
        .into_iter()
        .filter_map(|(limit, value)| value.map(|value| (limit, value)))
        .collect()
    }
}

#[derive(Args)]
pub(crate) struct PolicyArgs {
    // Allowed runtimes, such as `firecracker` or `docker/gvisor`.
    #[arg(long, value_delimiter = ',')]
    runtimes: Option<Vec<RuntimeChoice>>,

    #[arg(long)]
    gpus_allowed: Option<bool>,

    // An inclusive range such as 20000-20999, or `none`.
    #[arg(long)]
    host_ports: Option<String>,

    #[arg(long)]
    public_bind: Option<bool>,

    #[arg(long)]
    egress: Option<EgressMode>,

    // Labels every placement in the project must match.
    #[arg(long = "placement", value_parser = daemon::label)]
    placement: Vec<(String, String)>,

    #[arg(long)]
    clear_placement: bool,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[command(flatten)]
        quota: QuotaArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect {
        target: Option<String>,
    },

    Usage {
        target: Option<String>,
    },

    Set {
        target: String,

        #[command(flatten)]
        quota: QuotaArgs,

        // Clears a limit, such as `vcpus` or `memory_mib`.
        #[arg(long = "unset")]
        unset: Vec<Limit>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    Rm {
        target: String,
    },
}

#[derive(Subcommand)]
pub(crate) enum TokenCommand {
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

const MINUTE: Duration = Duration::from_secs(60);

const HOUR: Duration = Duration::from_secs(60 * 60);

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

fn parse_ttl(value: &str) -> Result<u64> {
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
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|address| address.ip().is_unspecified())
    });
    if servers.is_empty() || unspecified {
        return Err(Error::invalid(
            "this controller has no reachable API address; name controllers with --server NODE=HOST:PORT",
        ));
    }
    Ok(servers)
}

fn update(quota: &QuotaArgs, unset: Vec<Limit>, policy: PolicyArgs) -> Result<UpdateRequest> {
    let mut limits: Vec<(Limit, Option<u64>)> = quota
        .limits()
        .into_iter()
        .map(|(limit, value)| (limit, Some(value)))
        .collect();
    limits.extend(unset.into_iter().map(|limit| (limit, None)));
    let host_ports = policy
        .host_ports
        .map(|range| match range.as_str() {
            "none" => Ok(None),
            range => range.parse::<PortRange>().map(Some),
        })
        .transpose()?;
    let placement = if policy.clear_placement {
        Some(Labels::default())
    } else if policy.placement.is_empty() {
        None
    } else {
        Some(Labels::try_from(
            policy.placement.into_iter().collect::<BTreeMap<_, _>>(),
        )?)
    };
    Ok(UpdateRequest {
        limits,
        runtimes: policy
            .runtimes
            .map(|runtimes| runtimes.into_iter().collect()),
        gpus: policy.gpus_allowed,
        host_ports,
        public_bind: policy.public_bind,
        egress: policy.egress,
        placement,
    })
}

// The project named on the command line, or the selected one.
async fn current(client: &Client, target: Option<String>) -> Result<String> {
    if let Some(target) = target {
        return Ok(target);
    }

    let whoami: Whoami = client.get(route::WHOAMI).await?;
    whoami
        .project
        .ok_or_else(|| Error::invalid("name a project; every project is selected"))
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            quota,
            request,
        } => {
            let mut limits = Quota::default();
            for (limit, value) in quota.limits() {
                limits.set(limit, Some(value))?;
            }

            let request = CreateRequest {
                request_id: request.announce("project", json),
                name,
                quota: limits,
                policy: None,
            };
            let project: Project = client.post(route::PROJECTS, &request).await?;
            output::describe(json, &project)?;
        }
        Command::Ls => {
            let projects: Vec<Project> = client.get(route::PROJECTS).await?;
            output::describe(json, &projects)?;
        }
        Command::Inspect { target } => {
            let target = current(client, target).await?;
            let inspection: Inspection = client.get(&route::project(target)).await?;
            output::describe(json, &inspection)?;
        }
        Command::Usage { target } => {
            let target = current(client, target).await?;
            let inspection: Inspection = client.get(&route::project(target)).await?;
            output::describe(json, &usage(&inspection))?;
        }
        Command::Set {
            target,
            quota,
            unset,
            policy,
        } => {
            let request = update(&quota, unset, policy)?;
            let project: Project = client.post(&route::project(target), &request).await?;
            output::describe(json, &project)?;
        }
        Command::Rm { target } => {
            let project: Project = client
                .post(&route::project_remove(target), &serde_json::json!({}))
                .await?;
            output::describe(json, &project)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Serialize)]
struct Used {
    limit: &'static str,
    used: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    quota: Option<u64>,
    unit: &'static str,
}

fn usage(inspection: &Inspection) -> Vec<Used> {
    Limit::ALL
        .into_iter()
        .map(|limit| Used {
            limit: limit.as_str(),
            used: inspection.usage.get(limit),
            quota: inspection.project.quota.get(limit),
            unit: limit.unit(),
        })
        .collect()
}

// Project names for the PROJECT column that listings across every project
// add; None when the listing covers one project.
pub(crate) async fn column(client: &Client) -> Result<Option<ProjectNames>> {
    if !client.lists_all_projects() {
        return Ok(None);
    }

    let projects: Vec<Project> = client.get(route::PROJECTS).await?;
    Ok(Some(ProjectNames(
        projects
            .into_iter()
            .map(|project| (project.id, project.name))
            .collect(),
    )))
}

pub(crate) struct ProjectNames(BTreeMap<ProjectId, String>);

impl ProjectNames {
    pub(crate) fn header(names: Option<&Self>) -> &'static str {
        if names.is_some() { "PROJECT\t" } else { "" }
    }

    pub(crate) fn capsid(names: Option<&Self>, project: ProjectId) -> String {
        names.map_or_else(String::new, |names| {
            let name = names
                .0
                .get(&project)
                .cloned()
                .unwrap_or_else(|| project.to_string());
            format!("{name}\t")
        })
    }
}

pub(crate) async fn token(command: TokenCommand, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        TokenCommand::Create {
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
                (Some(current(client, None).await?), Some(role))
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
                Credentials::create(
                    ca.to_owned(),
                    servers(client, given).await?,
                    created.bearer.clone(),
                    project,
                )
                .write(&path)?;
                eprintln!(
                    "Token {} ({}) written to {}",
                    created.token.name,
                    created.token.id,
                    path.display()
                );
                output::describe(json, &created.token)?;
            } else if json {
                output::describe(json, &created)?;
            } else {
                eprintln!(
                    "Token {} ({}); the secret below is shown only once",
                    created.token.name, created.token.id
                );
                println!("{}", created.bearer);
            }
        }
        TokenCommand::Ls => {
            let tokens: Vec<Token> = client.get(route::TOKENS).await?;
            output::describe(json, &tokens)?;
        }
        TokenCommand::Inspect { target } => {
            let token: Token = client.get(&route::token(target)).await?;
            output::describe(json, &token)?;
        }
        TokenCommand::Revoke { target } => {
            let token: Token = client
                .post(&route::token_revoke(target), &serde_json::json!({}))
                .await?;
            output::describe(json, &token)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Args)]
pub(crate) struct ActivityArgs {
    #[arg(long)]
    token: Option<TokenId>,

    // How far back to read, such as 2h or 7d.
    #[arg(long, value_parser = parse_ttl)]
    since: Option<u64>,

    #[arg(long)]
    limit: Option<u32>,
}

pub(crate) async fn activity(args: ActivityArgs, client: &Client, json: bool) -> Result<ExitCode> {
    let mut query = Vec::new();
    if let Some(token) = args.token {
        query.push(format!("token={token}"));
    }

    if let Some(since) = args.since {
        let since = UnixMillis::now().as_ms().saturating_sub(since);
        query.push(format!("since={since}"));
    }

    if let Some(limit) = args.limit {
        query.push(format!("limit={limit}"));
    }

    let path = if query.is_empty() {
        route::ACTIVITY.to_owned()
    } else {
        format!("{}?{}", route::ACTIVITY, query.join("&"))
    };
    let entries: Vec<Entry> = client.get(&path).await?;
    output::show(json, &entries, |out| {
        writeln!(out, "TIME\tPRINCIPAL\tPROJECT\tREQUEST\tREQUEST_ID\tSTATUS")?;
        for entry in &entries {
            writeln!(
                out,
                "{}\t{}\t{}\t{} {}\t{}\t{}",
                entry.at.timestamp(),
                entry.principal,
                entry.project_name.as_deref().unwrap_or("-"),
                entry.method,
                entry.path,
                entry
                    .request_id
                    .map_or_else(|| "-".to_owned(), |id| id.to_string()),
                entry.status
            )?;
        }
        Ok(())
    })?;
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
    capsid_host::atomic_json(path, &credentials)?;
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

    use super::refresh_servers;
    use crate::testing::Result;

    #[test]
    fn test_whoami_rewrites_kept_credentials_when_the_controllers_change() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("team.json");
        let old = Server {
            node: NodeId::new(),
            address: "192.0.2.10:7443".into(),
        };
        Credentials::create(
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
