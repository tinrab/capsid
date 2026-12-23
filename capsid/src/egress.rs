use std::{fs::File, path::PathBuf, process::ExitCode};

use capsid_client::{Client, Query};
use capsid_egress::{
    access::{Definition, Entry, PutRequest, RemoveRequest},
    grants::{Grant, Inspection, OperationFilter, OperationPage},
};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressGrantId, EgressPolicy, EgressSelector, IdempotentRequest, Name, PolicyReference,
    RequestId, Validate, api::route,
};
use capsid_protocol::read_bounded;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    definition::MAX_DEFINITION_BYTES,
    output::{Output, Table},
};

const BROKERED: &str = "brokered:";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Show an instance's egress grant and what is left of its limits")]
    Status(TargetArgs),

    #[command(about = "Show a grant, with --details its policy and open operations too")]
    Grant {
        id: EgressGrantId,

        #[arg(
            long,
            help = "Show the policy, what is left, and the open operations too"
        )]
        details: bool,
    },

    #[command(about = "List the operations of a grant")]
    Operations {
        id: EgressGrantId,

        #[arg(long, help = "Start after this operation, for the next page")]
        after: Option<RequestId>,

        #[arg(
            long,
            default_value = "all",
            value_name = "all|open|closed|uncertain",
            help = "Only the operations in this state"
        )]
        state: OperationFilter,
    },

    #[command(about = "Revoke a grant, which ends the instance's egress under it")]
    Revoke {
        id: EgressGrantId,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Create or change an egress entry from a JSON file")]
    Put {
        name: Name,

        #[arg(long, help = "A policy or a broker route in JSON")]
        file: PathBuf,

        #[arg(
            long,
            help = "The revision of the entry to change; required for an entry that exists, and refused once it has another"
        )]
        expect: Option<PolicyReference>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the egress entries")]
    Ls,

    #[command(about = "Show an egress entry, by name or as ID:REVISION for one revision")]
    Inspect { entry: EgressSelector },

    #[command(about = "Remove an egress entry at the revision you name")]
    Rm {
        reference: PolicyReference,

        #[command(flatten)]
        request: RequestArgs,
    },
}

// A policy selector is a name or `ID:REVISION`, optionally prefixed with
// `brokered:` to route the instance's traffic through the broker.
pub(crate) async fn selection(client: &Client, selector: &str) -> Result<EgressPolicy> {
    let (brokered, selector) = match selector.strip_prefix(BROKERED) {
        Some(selector) => (true, selector),
        None => (false, selector),
    };
    let selector: EgressSelector = selector.parse()?;
    let entry: Entry = client.get(&route::egress_policy(&selector)).await?;
    if !matches!(entry.definition, Definition::Policy(_)) {
        return Err(Error::invalid(
            "egress requires a policy, not a broker route",
        ));
    }
    Ok(if brokered {
        EgressPolicy::Brokered(entry.reference)
    } else {
        EgressPolicy::Restricted(entry.reference)
    })
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Status(args) => {
            let path = route::instance_egress(&args.target);
            let inspection: Inspection = client.get(&path).await?;
            output.describe(&inspection)?;
        }
        Command::Grant { id, details: true } => {
            let inspection: Inspection = client.get(&route::egress_grant_inspection(id)).await?;
            output.describe(&inspection)?;
        }
        Command::Grant { id, details: false } => {
            let grant: Grant = client.get(&route::egress_grant(id)).await?;
            output.describe(&grant)?;
        }
        Command::Operations { id, after, state } => {
            let query = Query::new(route::egress_grant_operations(id))
                .with("state", state)
                .with_some("after", after);
            let page: OperationPage = client.get(&query.into_path()).await?;
            output.describe(&page)?;
        }
        Command::Revoke { id, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("egress revocation", output),
            };
            let grant: Grant = client
                .post(&route::egress_grant_revoke(id), &request)
                .await?;
            output.line(&grant, id)?;
        }
        Command::Put {
            name,
            file,
            expect,
            request,
        } => {
            let bytes = read_bounded(File::open(file)?, MAX_DEFINITION_BYTES)?;
            let definition: Definition = serde_json::from_slice(&bytes)
                .map_err(|error| Error::invalid("invalid network definition").with_source(error))?;
            definition.validate()?;
            let request = PutRequest {
                request_id: request.announce("egress change", output),
                expected: expect,
                definition,
            };
            let entry: Entry = client.post(&route::egress_name(&name), &request).await?;
            output.line(&entry, format_args!("{}\t{}", entry.name, entry.reference))?;
        }
        Command::Ls => {
            let entries: Vec<Entry> = client.list(route::EGRESS).await?;
            let mut table = Table::new("NAME\tKIND\tREFERENCE");
            for entry in &entries {
                let kind = match entry.definition {
                    Definition::Policy(_) => "policy",
                    Definition::Broker(_) => "broker",
                };
                table.row(format_args!("{}\t{kind}\t{}", entry.name, entry.reference));
            }

            output.table(&entries, table)?;
        }
        Command::Inspect { entry } => {
            let entry: Entry = client.get(&route::egress_policy(&entry)).await?;
            output.describe(&entry)?;
        }
        Command::Rm { reference, request } => {
            let request = RemoveRequest {
                request_id: request.announce("egress removal", output),
                reference,
            };
            let entry: Entry = client.post(route::EGRESS_REMOVE, &request).await?;
            output.line(&entry, &entry.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
