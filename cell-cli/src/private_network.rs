use std::process::ExitCode;

use cell::{
    client::Client,
    error::Result,
    private_network::{CreateRequest, Inspection, Network, NetworkSpec},
};
use cell_model::{
    IdempotentRequest,
    private_network::{Attachment, DnsLabel, ServicePort},
};
use clap::Subcommand;
use cell_model::api::route;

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

pub(crate) async fn run(client: &Client, command: Command, json: bool) -> Result<ExitCode> {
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
            output::print_json(&networks)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Inspect(args) => {
            let path = route::network_status(route::selector(&args.target)?);
            let network: Inspection = client.get(&path).await?;
            output::print_json(&network)?;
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
    output::print_json(&network)?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn attachment(
    client: &Client,
    target: Option<String>,
    provide: Vec<ServicePort>,
    allow: Vec<ServicePort>,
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
    };
    network.validate_attachment(&attachment)?;
    Ok(Some(attachment))
}
