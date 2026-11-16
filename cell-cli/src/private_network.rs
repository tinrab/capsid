use std::process::ExitCode;

use cell::{
    client::{Client, route},
    domain::{
        IdempotentRequest,
        private_network::{Attachment, Name, ServicePort},
    },
    error::Result,
    private_network::{CreateRequest, Inspection, Network, NetworkSpec},
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: Name,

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
            let path = format!("{}/status", route::select(route::NETWORKS, &args.target)?);
            let network: Inspection = client.get(&path).await?;
            output::print_json(&network)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Rm { target, request } => {
            let path = format!("{}/remove", route::select(route::NETWORKS, &target)?);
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
        .get(&route::select(route::NETWORKS, &target)?)
        .await?;
    let attachment = Attachment {
        network: network.id,
        provide,
        allow,
    };
    network.validate_attachment(&attachment)?;
    Ok(Some(attachment))
}
