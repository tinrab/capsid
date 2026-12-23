use std::{
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    Name, NodeId, Selector, Validate as _,
    api::route,
    edge::addresses::{
        AddressInspection, AddressStatus, BgpPassword, PutAddressRequest, SharedAddress, Sharing,
    },
    time::UnixMillis,
};
use clap::Subcommand;

use crate::{
    definition::{read_definition, read_secret},
    output::{Output, Table, or_dash},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create or replace an address that the edges started with --edge-shared have in common"
    )]
    Put {
        name: Name,

        #[arg(
            help = "A TOML file with the address, the labels of its edges, and a [bgp] or a [floating] table"
        )]
        file: PathBuf,

        #[arg(
            long,
            help = "A file with the password of the BGP sessions; an address put without it has none"
        )]
        password_file: Option<PathBuf>,
    },

    #[command(about = "List the addresses")]
    Ls,

    #[command(about = "Show which edges have an address, and why another doesn't")]
    Inspect { target: Selector },

    #[command(about = "Remove an address; its edges withdraw it at once")]
    Rm { target: Selector },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Put {
            name,
            file,
            password_file,
        } => {
            let wanted = PutAddressRequest {
                spec: read_definition(&file)?,
                password: password_file
                    .map(|path| -> Result<_> { Ok(BgpPassword::create(read_secret(&path)?)?) })
                    .transpose()?,
            };
            wanted.validate()?;
            let put: SharedAddress = client.post(&route::cluster_address(&name), &wanted).await?;
            output.line(&put, &put.name)?;
        }
        Command::Ls => {
            let found: Vec<AddressInspection> = client.get(route::CLUSTER_ADDRESSES).await?;
            let mut table = Table::new("NAME\tADDRESS\tSHARED BY\tEDGES\tANNOUNCED");
            for inspection in &found {
                let address = &inspection.address;
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    address.name,
                    address.spec.address,
                    kind(&address.spec.sharing),
                    inspection.edges.len(),
                    inspection.announced(),
                ));
            }

            output.table(&found, table)?;
        }
        Command::Inspect { target } => {
            let found: AddressInspection = client.get(&route::cluster_address(&target)).await?;
            output.show(&found, |out| show(out, &found))?;
        }
        Command::Rm { target } => {
            let removed: SharedAddress = client
                .post_empty(&route::cluster_address_remove(&target))
                .await?;
            output.line(&removed, &removed.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn kind(sharing: &Sharing) -> &'static str {
    match sharing {
        Sharing::Bgp(_) => "BGP",
        Sharing::Floating(_) => "floating",
    }
}

fn show(out: &mut impl Write, inspection: &AddressInspection) -> io::Result<()> {
    let AddressInspection { address, edges } = inspection;
    writeln!(
        out,
        "{}: {}, shared by {}",
        address.name,
        address.spec.address,
        kind(&address.spec.sharing)
    )?;
    let mut table = Table::new("NODE\tSTATE\tSINCE\tCONNECTIONS\tREASON");
    for (node, status) in edges {
        table.row(format_args!(
            "{node}\t{}\t{}\t{}\t{}",
            status.state,
            or_dash(status.since.map(UnixMillis::timestamp)),
            status.connections,
            or_dash(status.reason.as_deref()),
        ));
    }

    table.write(out)?;
    for (node, status) in edges {
        for session in &status.sessions {
            writeln!(
                out,
                "{node}: the BGP session with {} is {}",
                session.peer, session.state
            )?;
        }
    }

    for (node, status) in edges {
        let strangers = strangers(*node, status, inspection);
        if !strangers.is_empty() {
            writeln!(
                out,
                "{node}: a drain resets the connections that move to {}, with which it has no common link",
                strangers.join(", ")
            )?;
        }
    }
    Ok(())
}

// The edges to which connections of `node` would move and that can't pass them
// back to it.
fn strangers(node: NodeId, status: &AddressStatus, inspection: &AddressInspection) -> Vec<String> {
    if !status.serves() {
        return Vec::new();
    }

    inspection
        .edges
        .iter()
        .filter(|(other, theirs)| {
            **other != node && theirs.serves() && !theirs.neighbors.contains(&node)
        })
        .map(|(other, _)| other.to_string())
        .collect()
}
