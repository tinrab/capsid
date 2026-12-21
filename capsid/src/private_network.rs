use std::{collections::BTreeMap, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, Selector, Validate,
    api::route,
    private_network::{
        Attachment, Caller, CreateRequest, DnsLabel, HolderName, HttpRule, Import, Inspection,
        Network, NetworkSpec, OrdinalNames, ServicePort, ShareRequest,
    },
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    dataset::Audience,
    output::Output,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: DnsLabel,

        #[arg(long = "service", required_unless_present_any = ["like", "imports"])]
        services: Vec<ServicePort>,

        #[arg(
            long = "ordinals",
            help = "Ordinal names of a service, as SERVICE=COUNT: `db=3` names the replicas of a stateful workload that provides `db` as 0.db to 2.db"
        )]
        ordinals: Vec<OrdinalNames>,

        #[arg(
            long = "holder",
            help = "A holder name, as SERVICE=LEDGER: `kv=kv` names holder.kv, which reaches only the replica of `kv` whose attempt holds ledger kv's claim"
        )]
        holders: Vec<HolderName>,

        #[arg(
            long,
            conflicts_with_all = ["services", "ordinals", "holders"],
            help = "Copy another network's services, ordinal names, and addresses, so instances restored from its checkpoints reach the same addresses"
        )]
        like: Option<Selector>,

        #[arg(
            long = "import",
            conflicts_with = "like",
            help = "A service that a network in a project above shares, as NETWORK/SERVICE; members call it here under its name"
        )]
        imports: Vec<Import>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Let networks in the projects below import a service of a network, or no longer"
    )]
    Share {
        target: Selector,

        #[arg(long)]
        service: DnsLabel,

        #[arg(long, value_enum)]
        with: Audience,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    let network: Network = match command {
        Command::Create {
            name,
            services,
            ordinals,
            holders,
            like,
            imports,
            request,
        } => {
            let spec = match like {
                Some(source) => {
                    let source: Network = client.get(&route::network(&source)).await?;
                    NetworkSpec::like(name, &source)
                }
                None => NetworkSpec {
                    name,
                    services,
                    ordinals: ordinals
                        .into_iter()
                        .map(|names| (names.service, names.count))
                        .collect(),
                    holders: holders
                        .into_iter()
                        .map(|name| (name.service, name.ledger))
                        .collect(),
                    addresses: BTreeMap::new(),
                    imports,
                },
            };
            let request = CreateRequest {
                request_id: request.announce("network", output),
                spec,
            };
            request.spec.validate()?;
            client.post(route::NETWORKS, &request).await?
        }
        Command::Ls => {
            let networks: Vec<Network> = client.get(route::NETWORKS).await?;
            output.describe(&networks)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Inspect(args) => {
            let path = route::network_status(&args.target);
            let network: Inspection = client.get(&path).await?;
            output.describe(&network)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Share {
            target,
            service,
            with,
        } => {
            let request = ShareRequest {
                service,
                shared: with == Audience::Subtree,
            };
            client
                .post(&route::network_share(&target), &request)
                .await?
        }
        Command::Rm { target, request } => {
            let path = route::network_remove(&target);
            let request = IdempotentRequest {
                request_id: request.announce("network removal", output),
            };
            client.post(&path, &request).await?
        }
    };
    output.describe(&network)?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn attachment(
    client: &Client,
    target: Option<Selector>,
    provide: Vec<ServicePort>,
    allow: Vec<ServicePort>,
    callers: Vec<Caller>,
    http: Vec<HttpRule>,
) -> Result<Option<Attachment>> {
    let Some(target) = target else {
        return Ok(None);
    };
    let network: Network = client.get(&route::network(&target)).await?;
    let attachment = Attachment {
        network: network.id,
        provide,
        allow,
        callers,
        http,
    };
    network.validate_attachment(&attachment)?;
    Ok(Some(attachment))
}
