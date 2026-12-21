use std::{
    io::Write as _,
    num::{NonZeroU16, NonZeroU32},
    process::{ExitCode, Stdio},
    time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RequestId, Validate as _,
    api::route,
    edge::{
        Access, ApiKey, CreateKey, CreatedKey, KeyGrant, Limits, PutRoute, Route, RouteSpec,
        Target,
        passes::{OpenRoute, Opened},
    },
    time::UnixMillis,
};
use clap::{Args, Subcommand};
use tokio::process;

use crate::{
    cli::parse,
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Creates or changes a route from a host name to a service, a function, a script, a durable class, or the cluster's API"
    )]
    Put(Box<PutArgs>),

    Ls,

    Inspect {
        route: String,
    },

    Rm {
        route: String,
    },
}

#[derive(Args)]
pub(crate) struct PutArgs {
    name: Name,

    #[arg(
        long,
        requires = "port",
        conflicts_with_all = ["function", "script", "durable", "api"],
        required_unless_present_any = ["function", "script", "durable", "api"]
    )]
    service: Option<Name>,

    #[arg(long, help = "One of the service's `exposed_ports`")]
    port: Option<NonZeroU16>,

    #[arg(long, conflicts_with_all = ["port", "script", "durable", "api"])]
    function: Option<Name>,

    #[arg(
        long,
        conflicts_with_all = ["port", "durable", "api"],
        help = "A script of the project, which the project's script host runs"
    )]
    script: Option<Name>,

    #[arg(
        long,
        conflicts_with_all = ["port", "api"],
        help = "A durable class backed by a script; the key is the first path segment below the route's path"
    )]
    durable: Option<Name>,

    #[arg(
        long,
        conflicts_with = "port",
        help = "The cluster's API, for clients and agents on the internet; needs --access public and a cluster administrator"
    )]
    api: bool,

    #[arg(
        long,
        requires = "durable",
        help = "Takes the durable's key from this header instead of the path, such as x-room"
    )]
    key_header: Option<String>,

    #[arg(
        long,
        help = "Such as chat.acme.example; by default the route's name below the project's domain"
    )]
    host: Option<String>,

    #[arg(
        long,
        default_value = "/",
        help = "Takes the requests for this path and those below it"
    )]
    path: String,

    #[arg(
        long,
        default_value_t,
        help = "`key` for an API key, `people` also for those who open it with `capsid open`, or `public` for anyone"
    )]
    access: Access,

    #[arg(
        long,
        help = "Sends requests with the same value of this header to the same replica while it has room"
    )]
    sticky_header: Option<String>,

    #[arg(
        long,
        default_value_t = Limits::default().max_concurrency,
        help = "The most requests that one replica gets at once"
    )]
    concurrency: u32,

    #[arg(
        long,
        default_value_t = Limits::default().max_waiting,
        help = "The most requests that wait at each edge"
    )]
    waiting: u32,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long a request may wait for a replica, such as 5m"
    )]
    wait_timeout: Option<Duration>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long a request or its response may be silent, such as 5m"
    )]
    idle_timeout: Option<Duration>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long a whole request may take; there's no limit by default"
    )]
    request_timeout: Option<Duration>,

    #[arg(
        long,
        default_value_t = Limits::default().body_mib,
        help = "The largest request body, in MiB"
    )]
    body: u32,
}

impl PutArgs {
    fn spec(self) -> Result<RouteSpec> {
        let limits = Limits::default();
        let target = match (
            self.service,
            self.port,
            self.function,
            self.script,
            self.durable,
            self.api,
        ) {
            (Some(service), Some(port), None, None, None, false) => {
                Target::Service { service, port }
            }
            (None, None, Some(function), None, None, false) => Target::Function { function },
            (None, None, None, Some(script), None, false) => Target::Script { script },
            (None, None, None, None, Some(durable), false) => Target::Durable {
                durable,
                key_header: self.key_header,
            },
            (None, None, None, None, None, true) => Target::Api,
            _ => {
                return Err(Error::invalid(
                    "a route leads to --service and --port, to --function, to --script, to --durable, or to --api",
                ));
            }
        };
        let spec = RouteSpec {
            host: self.host,
            path: self.path,
            target,
            access: self.access,
            sticky_header: self.sticky_header,
            limits: Limits {
                max_concurrency: self.concurrency,
                max_waiting: self.waiting,
                wait_timeout_ms: self.wait_timeout.map_or(limits.wait_timeout_ms, millis),
                idle_timeout_ms: self.idle_timeout.map_or(limits.idle_timeout_ms, millis),
                request_timeout_ms: self.request_timeout.map(millis),
                body_mib: self.body,
            },
        };
        spec.validate()?;
        Ok(spec)
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Put(args) => {
            let path = route::edge_route(&args.name);
            let spec = args.spec()?;
            let put: Route = client.post(&path, &PutRoute { spec }).await?;
            output.describe(&put)?;
        }
        Command::Ls => {
            let routes: Vec<Route> = client.get(route::ROUTES).await?;
            let mut table =
                Table::listing(client, "NAME\tURL\tTARGET\tACCESS\tCERTIFICATE").await?;
            for route in &routes {
                table.project_row(
                    route.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        route.name,
                        // Without an edge, the name says where it will be.
                        route
                            .url
                            .clone()
                            .unwrap_or_else(|| format!("{}{}", route.host, route.spec.path)),
                        route.spec.target,
                        route.spec.access,
                        route
                            .certificate
                            .map_or_else(|| "-".to_owned(), |state| state.to_string())
                    ),
                );
            }

            output.table(&routes, table)?;
        }
        Command::Inspect { route } => {
            let found: Route = client.get(&route::edge_route(&route)).await?;
            output.describe(&found)?;
        }
        Command::Rm { route } => {
            let removed: Route = client.post_empty(&route::edge_route_remove(&route)).await?;
            output.describe(&removed)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Args)]
pub(crate) struct OpenArgs {
    #[arg(help = "The URL of a page behind a route for people")]
    url: String,

    #[arg(long, help = "Only prints the link, for a browser on another machine")]
    print: bool,
}

pub(crate) async fn open(args: OpenArgs, client: &Client, output: Output) -> Result<ExitCode> {
    open_url(args.url, args.print, client, output).await
}

// Prints a link to `url` that lets its first browser in, and opens it.
pub(crate) async fn open_url(
    url: String,
    print: bool,
    client: &Client,
    output: Output,
) -> Result<ExitCode> {
    let opened: Opened = client.post(route::ROUTE_PASSES, &OpenRoute { url }).await?;
    output.show(&opened, |out| writeln!(out, "{}", opened.url))?;
    if !print && !browse(&opened.url).await {
        eprintln!("no browser could be opened here; follow the link within a minute");
    }
    Ok(ExitCode::SUCCESS)
}

async fn browse(url: &str) -> bool {
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    process::Command::new(opener)
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success())
}

#[derive(Subcommand)]
pub(crate) enum KeyCommand {
    #[command(about = "Creates a key for the project's routes and prints its secret, once")]
    Create {
        name: Name,

        #[arg(
            long = "route",
            help = "A route that the key opens; repeat for several. Without one, it opens all of the project's"
        )]
        routes: Vec<Name>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long the key works, such as 90d"
        )]
        ttl: Option<Duration>,

        #[arg(long, help = "The most requests a minute at each edge")]
        requests_per_minute: Option<NonZeroU32>,
    },

    Ls,

    Rm {
        key: String,
    },
}

pub(crate) async fn run_key(
    command: KeyCommand,
    client: &Client,
    output: Output,
) -> Result<ExitCode> {
    match command {
        KeyCommand::Create {
            name,
            routes,
            ttl,
            requests_per_minute,
        } => {
            let grant = KeyGrant {
                routes: routes.into_iter().collect(),
                expires_at: ttl.map(|ttl| UnixMillis::now() + ttl),
                requests_per_minute,
            };
            grant.validate()?;
            let request = CreateKey {
                request: RequestId::new(),
                name,
                grant,
            };
            let created: CreatedKey = client.post(route::API_KEYS, &request).await?;
            output.describe(&created)?;
        }
        KeyCommand::Ls => {
            let keys: Vec<ApiKey> = client.get(route::API_KEYS).await?;
            let mut table = Table::listing(client, "NAME\tROUTES\tID").await?;
            for key in &keys {
                let routes = if key.grant.routes.is_empty() {
                    "all".to_owned()
                } else {
                    let names: Vec<&str> = key.grant.routes.iter().map(Name::as_str).collect();
                    names.join(",")
                };
                table.project_row(
                    key.project,
                    format_args!("{}\t{routes}\t{}", key.name, key.id),
                );
            }

            output.table(&keys, table)?;
        }
        KeyCommand::Rm { key } => {
            let removed: ApiKey = client.post_empty(&route::api_key_remove(&key)).await?;
            output.describe(&removed)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
