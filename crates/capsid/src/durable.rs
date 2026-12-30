use std::{
    fmt,
    io::{Write, stdout},
    path::PathBuf,
    process::ExitCode,
    str::FromStr,
};

use capsid_client::{Client, Query, forward::Forwarder};
use capsid_error::{Error, Result};
use capsid_model::{
    Selector,
    api::route,
    durable::{
        ClassRequest, ClassSpec, Durable, DurableClass, Inspected, Inspection, Removed, Shard,
        parse_target,
    },
    image::build,
};
use clap::Subcommand;
use hyper::{Method, body::Bytes};

use crate::{
    build::build_manifest,
    cli::{ConfirmArgs, PlacementArgs, RequestArgs, TargetArgs},
    definition::read_manifest,
    http,
    instance::forward,
    output::{Output, Table, or_dash},
};

// A durable, as `CLASS/KEY`.
#[derive(Debug, Clone)]
pub(crate) struct Target {
    class: Selector,

    key: String,
}

impl FromStr for Target {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (class, key) = parse_target(value)?;
        Ok(Self {
            class: class.parse()?,
            key: key.to_owned(),
        })
    }
}

impl fmt::Display for Target {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.class, self.key)
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "Durable classes: what runs for a key, and how its storage is kept"
    )]
    Class(ClassCommand),

    #[command(about = "List the sandboxes of a class")]
    Ls { class: Selector },

    #[command(about = "List the shards of a class with storage, with their owners and replicas")]
    Shards { class: Selector },

    #[command(about = "Show the durable of a key")]
    Inspect { target: Target },

    #[command(
        about = "Start the sandbox for a key, creating it on first use, and wait until it is ready"
    )]
    Activate { target: Target },

    #[command(about = "Replace the sandbox's instance; its volume stays")]
    Restart { target: Target },

    #[command(
        about = "Remove the sandbox with its instance and volume, or delete a script durable's storage"
    )]
    Rm {
        target: Target,

        #[command(flatten)]
        confirm: ConfirmArgs,
    },

    #[command(
        about = "Forward a local port to the class port of the sandbox, keeping it up while connections are open"
    )]
    Forward {
        target: Target,

        #[arg(default_value_t = 0)]
        local_port: u16,
    },

    #[command(
        about = "Send one HTTP request to the durable and print the response body: to the class port of a sandbox, which starts for it, or to the object of a script class"
    )]
    Fetch {
        target: Target,

        #[arg(default_value = "/")]
        path: String,

        #[arg(long, short = 'X', default_value = "GET", help = "The HTTP method")]
        method: String,

        #[arg(long, short = 'd', help = "The body to send")]
        data: Option<String>,
    },
}

#[derive(Subcommand)]
pub(crate) enum ClassCommand {
    #[command(about = "Create a class from a file")]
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
    Set {
        target: Selector,

        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the classes")]
    Ls,

    #[command(about = "Show a class")]
    Inspect(TargetArgs),

    #[command(about = "Remove a class")]
    Rm(TargetArgs),
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Class(command) => class(command, client, output).await?,
        Command::Ls { class } => {
            let durables: Vec<Durable> = client.get(&route::durables(&class)).await?;
            let mut table = Table::new("KEY\tSTATE\tREVISION\tINSTANCE");
            for durable in &durables {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}",
                    durable.key,
                    durable.state,
                    durable.revision,
                    or_dash(durable.instance)
                ));
            }

            output.table(&durables, table)?;
        }
        Command::Shards { class } => {
            let shards: Vec<Shard> = client.get(&route::durable_class_shards(&class)).await?;
            let mut table = Table::new("SHARD\tGENERATION\tOWNER\tNODE\tREPLICAS\tWAITING");
            for shard in &shards {
                let replicas: Vec<String> =
                    shard.replicas.iter().map(ToString::to_string).collect();
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}\t{}",
                    shard.index,
                    shard.generation,
                    or_dash(shard.owner.map(|owner| owner.instance)),
                    or_dash(shard.owner.map(|owner| owner.node)),
                    or_dash((!replicas.is_empty()).then(|| replicas.join(","))),
                    or_dash(shard.waiting.as_ref())
                ));
            }

            output.table(&shards, table)?;
        }
        Command::Inspect { target } => {
            let path = route::durable(&target.class, &target.key);
            let inspected: Inspected = client.get(&path).await?;
            output.describe(&inspected)?;
        }
        Command::Activate { target } => {
            let activated = activate(client, &target).await?;
            output.show(&activated, |out| match &activated.instance {
                Some(instance) => writeln!(out, "{}", instance.id),
                None => Ok(()),
            })?;
        }
        Command::Restart { target } => {
            let path = route::durable_restart(&target.class, &target.key);
            let durable: Durable = client.post_empty(&path).await?;
            output.line(&durable, &target)?;
        }
        Command::Rm { target, confirm } => {
            confirm.require("the durable with everything it stored")?;
            let path = route::durable_remove(&target.class, &target.key);
            let removed: Removed = client.post_empty(&path).await?;
            output.line(&removed, &target)?;
        }
        Command::Forward { target, local_port } => {
            forward(client, &target, local_port, output).await?;
        }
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
            let (mut spec, build): (ClassSpec, _) = read_manifest(&file)?;
            spec.placement = placement.over(spec.placement)?;
            build_image(client, &mut spec, build, output).await?;
            let request = ClassRequest {
                spec,
                request_id: request.announce("durable class creation", output),
            };
            let class: DurableClass = client.post(route::DURABLE_CLASSES, &request).await?;
            show_class(&class, output)?;
        }
        ClassCommand::Set {
            target,
            file,
            request,
        } => {
            let (mut spec, build): (ClassSpec, _) = read_manifest(&file)?;
            build_image(client, &mut spec, build, output).await?;
            let request = ClassRequest {
                spec,
                request_id: request.announce("durable class change", output),
            };
            let path = route::durable_class(&target);
            let class: DurableClass = client.post(&path, &request).await?;
            show_class(&class, output)?;
        }
        ClassCommand::Ls => {
            let classes: Vec<DurableClass> = client.get(route::DURABLE_CLASSES).await?;
            let mut table = Table::listing(client, "NAME\tBACKEND\tREVISION\tSTATE\tID").await?;
            for class in &classes {
                table.project_row(
                    class.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        class.spec.name,
                        backend(&class.spec),
                        class.revision,
                        class.state,
                        class.id
                    ),
                );
            }

            output.table(&classes, table)?;
        }
        ClassCommand::Inspect(args) => {
            let class: DurableClass = client.get(&route::durable_class(&args.target)).await?;
            output.describe(&class)?;
        }
        ClassCommand::Rm(args) => {
            let path = route::durable_class_remove(&args.target);
            let class: DurableClass = client.post_empty(&path).await?;
            show_class(&class, output)?;
        }
    }
    Ok(())
}

async fn build_image(
    client: &Client,
    spec: &mut ClassSpec,
    build: Option<build::Spec>,
    output: Output,
) -> Result<()> {
    if let (Some(image), Some(build)) = (&mut spec.image, build) {
        *image = build_manifest(client, image, build, output).await?;
    }
    Ok(())
}

fn show_class(class: &DurableClass, output: Output) -> Result<()> {
    output.line(class, &class.spec.name)?;
    Ok(())
}

// What serves the keys of a class: a script, or sandboxes of an image.
fn backend(spec: &ClassSpec) -> String {
    match &spec.script {
        Some(script) => format!("script {script}"),
        None => or_dash(spec.image.as_ref()),
    }
}

async fn activate(client: &Client, target: &Target) -> Result<Inspection> {
    let path = route::durable_activate(&target.class, &target.key);
    Ok(client.post_empty(&path).await?)
}

async fn forward(client: &Client, target: &Target, local_port: u16, output: Output) -> Result<()> {
    let class: DurableClass = client.get(&route::durable_class(&target.class)).await?;
    let port = class.spec.port.ok_or_else(|| {
        Error::unsupported(format!(
            "durable class {} is backed by a script and has no sandbox port",
            class.spec.name
        ))
    })?;
    // An open connection keeps the sandbox up: its worker reports it. One that
    // stopped starts again for the next.
    let connect = async || {
        let instance = activate(client, target)
            .await?
            .instance
            .ok_or_else(|| Error::conflict("the durable sandbox has no instance"))?;
        Ok::<_, Error>(client.attach_tcp(instance.id, port).await?)
    };
    forward::serve(
        local_port,
        &format!("durable sandbox {target} port {port}"),
        connect,
        output,
    )
    .await
}

// Through the API, which reaches the durable wherever it runs.
async fn fetch(
    client: &Client,
    target: &Target,
    path: &str,
    method: &str,
    data: Option<&str>,
) -> Result<ExitCode> {
    http::check_request(method, path)?;
    let uri = Query::new(route::durable_fetch(&target.class, &target.key))
        .with("path", path)
        .into_path();
    let method = Method::from_bytes(method.as_bytes())
        .map_err(|error| Error::invalid("invalid request method").with_source(error))?;
    let request = hyper::Request::builder()
        .method(method)
        .uri(uri)
        .body(Bytes::from(data.unwrap_or_default().to_owned()))
        .map_err(|error| Error::invalid("invalid durable request").with_source(error))?;
    let response = Forwarder::new(client.clone()).forward(request).await?;
    http::print_response(response, &mut stdout()).await
}
