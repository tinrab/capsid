use std::{
    io::Write,
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU16,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Attachment, Client, forward::Forwarder};
use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{
    Selector,
    api::route,
    durable::{
        ClassRequest, ClassSpec, Durable, DurableClass, Inspection, Removed, Shard, parse_target,
    },
};
use clap::Subcommand;
use futures_util::{StreamExt, stream::FuturesUnordered};
use http_body_util::BodyExt as _;
use hyper::{Method, body::Bytes};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::{
    io,
    net::{TcpListener, TcpStream},
    time::interval,
};

use crate::{
    cli::{PlacementArgs, RequestArgs, TargetArgs},
    definition::read_definition,
    http,
    output::{Output, Table},
};

const MAX_CONNECTIONS: usize = 16;

// The shortest wait between two activations that keep a forwarded sandbox up.
const MIN_RENEWAL: Duration = Duration::from_secs(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(subcommand)]
    Class(ClassCommand),

    #[command(about = "List the sandboxes of a class")]
    Ls {
        class: Selector,
    },

    #[command(about = "List the shards of a script class, with the host that owns each")]
    Shards {
        class: Selector,
    },

    Inspect {
        target: String,
    },

    #[command(
        about = "Start the sandbox for a key, creating it on first use, and wait until it is ready"
    )]
    Activate {
        target: String,
    },

    #[command(about = "Replace the sandbox's instance; its volume stays")]
    Restart {
        target: String,
    },

    #[command(
        about = "Remove the sandbox with its instance and volume, or delete a script durable's storage"
    )]
    Rm {
        target: String,
    },

    #[command(
        about = "Forward a local port to the class port of the sandbox, keeping it up while connections are open"
    )]
    Forward {
        target: String,

        #[arg(default_value_t = 0)]
        local_port: u16,
    },

    #[command(
        about = "Send one HTTP request to the durable and print the response body: to the class port of a sandbox, which starts for it, or to the object of a script class"
    )]
    Fetch {
        target: String,

        #[arg(default_value = "/")]
        path: String,

        #[arg(long, short = 'X', default_value = "GET")]
        method: String,

        #[arg(long, short = 'd')]
        data: Option<String>,
    },
}

#[derive(Subcommand)]
pub(crate) enum ClassCommand {
    Create {
        file: PathBuf,

        #[command(flatten)]
        placement: PlacementArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Apply a changed definition; a change to what the sandboxes run makes a new revision, which each sandbox moves to the next time it starts"
    )]
    Update {
        target: Selector,

        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Rm(TargetArgs),
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Class(command) => class(command, client, output).await?,
        Command::Ls { class } => {
            let result: Vec<Durable> = client.get(&route::durables(&class)).await?;
            output.describe(&result)?;
        }
        Command::Shards { class } => {
            let shards: Vec<Shard> = client.get(&route::durable_class_shards(&class)).await?;
            let mut table = Table::new("SHARD\tGENERATION\tOWNER\tNODE\tREPLICAS\tWAITING");
            for shard in &shards {
                let (owner, node) = shard.owner.map_or_else(
                    || ("-".to_owned(), "-".to_owned()),
                    |owner| (owner.instance.to_string(), owner.node.to_string()),
                );
                let replicas: Vec<String> =
                    shard.replicas.iter().map(ToString::to_string).collect();
                table.row(format_args!(
                    "{}\t{}\t{owner}\t{node}\t{}\t{}",
                    shard.index,
                    shard.generation,
                    if replicas.is_empty() {
                        "-".to_owned()
                    } else {
                        replicas.join(",")
                    },
                    shard.waiting.as_deref().unwrap_or("-")
                ));
            }

            output.table(&shards, table)?;
        }
        Command::Inspect { target } => {
            let (class, key) = parse_target(&target)?;
            let result: Inspection = client.get(&route::durable(class, key)).await?;
            output.describe(&result)?;
        }
        Command::Activate { target } => {
            let result = activate(client, &target).await?;
            output.show(&result, |out| match &result.instance {
                Some(instance) => writeln!(out, "{}", instance.id),
                None => Ok(()),
            })?;
        }
        Command::Restart { target } => {
            let (class, key) = parse_target(&target)?;
            let result: Durable = client
                .post_empty(&route::durable_restart(class, key))
                .await?;
            output.describe(&result)?;
        }
        Command::Rm { target } => {
            let (class, key) = parse_target(&target)?;
            let result: Removed = client
                .post_empty(&route::durable_remove(class, key))
                .await?;
            output.describe(&result)?;
        }
        Command::Forward { target, local_port } => forward(client, &target, local_port).await?,
        Command::Fetch {
            target,
            path,
            method,
            data,
        } => return fetch(client, &target, &path, &method, data.as_deref()).await,
    }
    Ok(ExitCode::SUCCESS)
}

async fn class(command: ClassCommand, client: &Client, output: Output) -> Result<()> {
    match command {
        ClassCommand::Create {
            file,
            placement,
            request,
        } => {
            let mut spec: ClassSpec = read_definition(&file)?;
            spec.placement = placement.over(spec.placement)?;
            let request = ClassRequest {
                spec,
                request_id: request.announce("durable class", output),
            };
            let result: DurableClass = client.post(route::DURABLE_CLASSES, &request).await?;
            output.describe(&result)?;
        }
        ClassCommand::Update {
            target,
            file,
            request,
        } => {
            let request = ClassRequest {
                spec: read_definition::<ClassSpec>(&file)?,
                request_id: request.announce("durable class", output),
            };
            let path = route::durable_class_update(&target);
            let result: DurableClass = client.post(&path, &request).await?;
            output.describe(&result)?;
        }
        ClassCommand::Ls => {
            let result: Vec<DurableClass> = client.get(route::DURABLE_CLASSES).await?;
            output.describe(&result)?;
        }
        ClassCommand::Inspect(args) => {
            let result: DurableClass = client.get(&route::durable_class(&args.target)).await?;
            output.describe(&result)?;
        }
        ClassCommand::Rm(args) => {
            let path = route::durable_class_remove(&args.target);
            let result: DurableClass = client.post_empty(&path).await?;
            output.describe(&result)?;
        }
    }
    Ok(())
}

async fn activate(client: &Client, target: &str) -> Result<Inspection> {
    let (class, key) = parse_target(target)?;
    client
        .post_empty(&route::durable_activate(class, key))
        .await
        .map_err(Error::from)
}

// The port of an image class's sandboxes.
fn class_port(class: &DurableClass) -> Result<NonZeroU16> {
    class.spec.port.ok_or_else(|| {
        Error::unsupported(format!(
            "durable class {} is backed by a script and has no sandbox port",
            class.spec.name
        ))
    })
}

// Activates the sandbox and connects to its class port.
async fn connect(client: &Client, target: &str, class: &DurableClass) -> Result<Attachment> {
    let port = class_port(class)?;
    let inspection = activate(client, target).await?;
    let instance = inspection
        .instance
        .ok_or_else(|| Error::conflict("the durable sandbox has no instance"))?;
    Ok(client.attach_tcp(instance.id, port).await?)
}

async fn find_class(client: &Client, target: &str) -> Result<DurableClass> {
    let (class, _) = parse_target(target)?;
    Ok(client.get(&route::durable_class(class)).await?)
}

async fn forward(client: &Client, target: &str, local_port: u16) -> Result<()> {
    let class = find_class(client, target).await?;
    let port = class_port(&class)?;
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, local_port)).await?;
    let mut shutdown = Shutdown::listen()?;
    eprintln!(
        "forwarding {} -> durable sandbox {target} port {port}",
        listener.local_addr()?
    );
    let renewal = Duration::from_millis(class.spec.idle_ms() / 3).max(MIN_RENEWAL);
    let mut renew = interval(renewal);
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(()),
            Some(()) = connections.next(), if !connections.is_empty() => {}
            _ = renew.tick(), if !connections.is_empty() => {
                if let Err(error) = activate(client, target).await {
                    eprintln!("durable sandbox {target} activation: {}", error.report());
                }
            }
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (socket, _) = accepted?;
                connections.push(relay(client, target, &class, socket));
            }
        }
    }
}

async fn relay(client: &Client, target: &str, class: &DurableClass, mut socket: TcpStream) {
    let result = async {
        let mut remote = connect(client, target, class).await?;
        io::copy_bidirectional(&mut socket, &mut remote).await?;
        Ok::<_, Error>(())
    }
    .await;
    if let Err(error) = result {
        eprintln!(
            "durable sandbox {target} forwarding connection: {}",
            error.report()
        );
    }
}

// Through the API, which reaches the durable wherever it runs.
async fn fetch(
    client: &Client,
    target: &str,
    path: &str,
    method: &str,
    data: Option<&str>,
) -> Result<ExitCode> {
    http::check_request(method, path)?;
    let (class, key) = parse_target(target)?;
    let uri = format!(
        "{}?path={}",
        route::durable_fetch(class, key),
        utf8_percent_encode(path, NON_ALPHANUMERIC)
    );
    let method = Method::from_bytes(method.as_bytes())
        .map_err(|error| Error::invalid("invalid request method").with_source(error))?;
    let request = hyper::Request::builder()
        .method(method)
        .uri(uri)
        .body(Bytes::from(data.unwrap_or_default().to_owned()))
        .map_err(|error| Error::invalid("invalid durable request").with_source(error))?;
    let response = Forwarder::new(client.clone()).forward(request).await?;
    let status = response.status();
    let body = match response.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(never) => match never {},
    };
    std::io::stdout().write_all(&body)?;
    if status.is_success() || status.is_redirection() {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("HTTP status {}", status.as_u16());
        Ok(ExitCode::FAILURE)
    }
}
