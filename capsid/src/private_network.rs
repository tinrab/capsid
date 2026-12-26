use std::{collections::BTreeMap, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    Selector, Validate,
    api::route,
    private_network::{
        Attachment, CreateRequest, DnsLabel, HolderName, Import, Inspection, Network, NetworkSpec,
        NetworkTarget, OrdinalNames, ServicePort, ShareRequest,
    },
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs},
    dataset::Audience,
    output::{Output, Table, joined},
};

// The network that an instance joins, and what it calls there.
#[derive(Args)]
pub(crate) struct AttachmentArgs {
    #[arg(long, help = "The private network to join")]
    network: Option<NetworkTarget>,

    #[arg(
        long = "allow-service",
        requires = "network",
        value_name = "NAME:PORT",
        help = "A service of the network that the instance may call; repeat for several"
    )]
    allowed_services: Vec<ServicePort>,
}

impl AttachmentArgs {
    pub(crate) fn attachment(self) -> Option<Attachment<NetworkTarget>> {
        self.network.map(|network| Attachment {
            network,
            provide: Vec::new(),
            allow: self.allowed_services,
            callers: Vec::new(),
            http: Vec::new(),
        })
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a network from the services its members provide")]
    Create {
        name: DnsLabel,

        #[arg(long = "service", required_unless_present_any = ["like", "imports"], value_name = "NAME:PORT", help = "A service that members may provide; repeat for several")]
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

    #[command(about = "List the networks")]
    Ls,

    #[command(about = "Show a network with its members")]
    Inspect(TargetArgs),

    #[command(about = "Remove a network")]
    Rm(TargetArgs),

    #[command(
        about = "Let networks in the projects below import a service of a network, or no longer"
    )]
    Share {
        target: Selector,

        #[arg(long, help = "The service to share")]
        service: DnsLabel,

        #[arg(
            long,
            value_enum,
            help = "Who may import the service beside its own project"
        )]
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
                    let source: Inspection = client.get(&route::network(&source)).await?;
                    NetworkSpec::like(name, &source.network)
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
                request_id: request.announce("network creation", output),
                spec,
            };
            request.spec.validate()?;
            client.post(route::NETWORKS, &request).await?
        }
        Command::Ls => {
            let networks: Vec<Network> = client.get(route::NETWORKS).await?;
            let mut table = Table::listing(client, "NAME\tSERVICES").await?;
            for network in &networks {
                let services = network.services.iter().map(|service| service.name.as_str());
                table.project_row(
                    network.project,
                    format_args!("{}\t{}", network.name, joined(services)),
                );
            }

            output.table(&networks, table)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Inspect(args) => {
            let path = route::network(&args.target);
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
        Command::Rm(args) => {
            client
                .post_empty(&route::network_remove(&args.target))
                .await?
        }
    };
    output.line(&network, &network.name)?;
    Ok(ExitCode::SUCCESS)
}
