use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, Validate,
    api::route,
    private_network::{
        Attachment, Caller, CreateRequest, DnsLabel, Inspection, Network, NetworkSpec, ServicePort,
    },
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: DnsLabel,

        #[arg(long = "service", required = true)]
        services: Vec<ServicePort>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    let network: Network = match command {
        Command::Create {
            name,
            services,
            request,
        } => {
            let request = CreateRequest {
                request_id: request.announce("network", json),
                spec: NetworkSpec { name, services },
            };
            request.spec.validate()?;
            client.post(route::NETWORKS, &request).await?
        }
        Command::Ls => {
            let networks: Vec<Network> = client.get(route::NETWORKS).await?;
            output::describe(json, &networks)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Inspect(args) => {
            let path = route::network_status(route::selector(&args.target)?);
            let network: Inspection = client.get(&path).await?;
            output::describe(json, &network)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Rm { target, request } => {
            let path = route::network_remove(route::selector(&target)?);
            let request = IdempotentRequest {
                request_id: request.announce("network removal", json),
            };
            client.post(&path, &request).await?
        }
    };
    output::describe(json, &network)?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn attachment(
    client: &Client,
    target: Option<String>,
    provide: Vec<ServicePort>,
    allow: Vec<ServicePort>,
    callers: Vec<Caller>,
) -> Result<Option<Attachment>> {
    let Some(target) = target else {
        return Ok(None);
    };
    let network: Network = client
        .get(&route::network(route::selector(&target)?))
        .await?;
    let attachment = Attachment {
        network: network.id,
        provide,
        allow,
        callers,
    };
    network.validate_attachment(&attachment)?;
    Ok(Some(attachment))
}
