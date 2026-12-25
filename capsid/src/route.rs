use std::{
    num::{NonZeroU16, NonZeroU32},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, Validate as _,
    api::route,
    edge::{
        Access, ApiKey, CreateKeyRequest, CreatedKey, KeyGrant, Limits, PutRouteRequest, Route,
        RouteSpec, Target,
        passes::{OpenRoute, Opened},
    },
    time::UnixMillis,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs, parse},
    output::{Output, Table, or_dash},
    web_page,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create or change a route from a host name to a service, a sandbox, the screens of sandboxes, a function, a script, a durable class, or the cluster's API"
    )]
    Put(Box<PutArgs>),

    #[command(about = "List the routes")]
    Ls,

    #[command(about = "Show a route")]
    Inspect(TargetArgs),

    #[command(about = "Remove a route")]
    Rm(TargetArgs),
}

#[derive(Args)]
#[group(required = true, multiple = false)]
struct TargetFlags {
    #[arg(long, requires = "port", help = "The service the route leads to")]
    service: Option<Name>,

    #[arg(
        long,
        requires = "port",
        help = "The sandbox the route leads to; needs `instance.exec` on it"
    )]
    sandbox: Option<Name>,

    #[arg(
        long,
        help = "The screens of the project's sandboxes that run with --screen, each at its sandbox's name below the route's path; needs --access people or key, and `instance.exec` on the project"
    )]
    screens: bool,

    #[arg(long, help = "The function the route calls")]
    function: Option<Name>,

    #[arg(
        long,
        help = "A script of the project, which the project's script host runs"
    )]
    script: Option<Name>,

    #[arg(
        long,
        help = "A durable class backed by a script; the key is the first path segment below the route's path"
    )]
    durable: Option<Name>,

    #[arg(
        long,
        help = "The cluster's API, for clients and agents on the internet; needs --access public and a cluster administrator"
    )]
    api: bool,
}

#[derive(Args)]
pub(crate) struct PutArgs {
    name: Name,

    #[command(flatten)]
    target: TargetFlags,

    #[arg(
        long,
        help = "The port of --service, one of its `exposed_ports`, or any port of --sandbox"
    )]
    port: Option<NonZeroU16>,

    #[arg(
        long,
        requires = "durable",
        help = "Take the durable's key from this header instead of the path, such as x-room"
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
        help = "The requests it takes: those for this path and below it"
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
        help = "Send requests with the same value of this header to the same replica while it has room"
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

impl TargetFlags {
    fn target(self, port: Option<NonZeroU16>, key_header: Option<String>) -> Result<Target> {
        let of = |port: Option<NonZeroU16>| {
            port.ok_or_else(|| Error::invalid("--service and --sandbox need a --port"))
        };
        let target = if let Some(service) = self.service {
            Target::Service {
                service,
                port: of(port)?,
            }
        } else if let Some(sandbox) = self.sandbox {
            Target::Sandbox {
                sandbox,
                port: of(port)?,
            }
        } else if port.is_some() {
            return Err(Error::invalid("--port goes with --service or --sandbox"));
        } else if self.screens {
            Target::Screens
        } else if let Some(function) = self.function {
            Target::Function { function }
        } else if let Some(script) = self.script {
            Target::Script { script }
        } else if let Some(durable) = self.durable {
            Target::Durable {
                durable,
                key_header,
            }
        } else {
            Target::Api
        };
        Ok(target)
    }
}

impl PutArgs {
    fn spec(self) -> Result<RouteSpec> {
        let limits = Limits::default();
        let target = self.target.target(self.port, self.key_header)?;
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
            let put: Route = client.post(&path, &PutRouteRequest { spec }).await?;
            output.line(&put, &put.name)?;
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
                        or_dash(route.certificate)
                    ),
                );
            }

            output.table(&routes, table)?;
        }
        Command::Inspect(args) => {
            let found: Route = client.get(&route::edge_route(&args.target)).await?;
            output.describe(&found)?;
        }
        Command::Rm(args) => {
            let removed: Route = client
                .post_empty(&route::edge_route_remove(&args.target))
                .await?;
            output.line(&removed, &removed.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Args)]
pub(crate) struct OpenArgs {
    #[arg(help = "The URL of a page behind a route for people")]
    url: String,

    #[arg(long, help = "Only print the link, for a browser on another machine")]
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
    output.line(&opened, &opened.url)?;
    if !print && !web_page::open(&opened.url).await {
        output.progress("no browser could be opened here; follow the link within a minute");
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Subcommand)]
pub(crate) enum KeyCommand {
    #[command(about = "Create a key for the project's routes and print its secret, once")]
    Create {
        name: Name,

        #[arg(
            long = "route",
            help = "A route that the key opens; repeat for several, or leave it out for all of the project's"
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

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the keys, without their secrets")]
    Ls,

    #[command(about = "Remove a key")]
    Rm(TargetArgs),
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
            request,
        } => {
            let grant = KeyGrant {
                routes: routes.into_iter().collect(),
                expires_at: ttl.map(|ttl| UnixMillis::now() + ttl),
                requests_per_minute,
            };
            grant.validate()?;
            let request = CreateKeyRequest {
                request_id: request.announce("key creation", output),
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
        KeyCommand::Rm(args) => {
            let removed: ApiKey = client
                .post_empty(&route::api_key_remove(&args.target))
                .await?;
            output.line(&removed, &removed.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
