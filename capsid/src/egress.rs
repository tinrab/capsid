use std::{fmt::Write as _, fs::File, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_egress::{
    access::{Definition, Entry, PutRequest, RemoveRequest},
    grants::{Grant, Inspection, OperationFilter, OperationPage},
};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressGrantId, EgressPolicy, EgressSelector, IdempotentRequest, NAME, PolicyReference,
    RequestId, Validate, api::route,
};
use capsid_protocol::read_bounded;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::Output,
};

const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

const BROKERED: &str = "brokered:";

#[derive(Subcommand)]
pub(crate) enum Command {
    Status(TargetArgs),

    Grant {
        id: EgressGrantId,

        #[arg(long)]
        details: bool,
    },

    Operations {
        id: EgressGrantId,

        #[arg(long)]
        after: Option<RequestId>,

        #[arg(long, default_value = "all", value_name = "all|open|closed|uncertain")]
        state: OperationFilter,
    },

    Revoke {
        id: EgressGrantId,

        #[command(flatten)]
        request: RequestArgs,
    },

    Put {
        name: String,

        #[arg(long)]
        file: PathBuf,

        #[arg(long)]
        expect: Option<PolicyReference>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls {
        #[arg(long)]
        after: Option<String>,
    },

    #[command(about = "Show an egress entry, by name or as ID:REVISION for one revision")]
    Inspect {
        entry: EgressSelector,
    },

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
        Command::Grant { id, details } => grant(client, id, details, output).await?,
        Command::Operations { id, after, state } => {
            operations(client, id, after, state, output).await?;
        }
        Command::Revoke { id, request } => revoke(client, id, request, output).await?,
        Command::Put {
            name,
            file,
            expect,
            request,
        } => put(client, name, file, expect, request, output).await?,
        Command::Ls { after } => list(client, after, output).await?,
        Command::Inspect { entry } => {
            let entry: Entry = client.get(&route::egress_policy(&entry)).await?;
            output.describe(&entry)?;
        }
        Command::Rm { reference, request } => remove(client, reference, request, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn remove(
    client: &Client,
    reference: PolicyReference,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = RemoveRequest {
        request_id: request.announce("egress removal", output),
        reference,
    };
    let entry: Entry = client.post(route::EGRESS_REMOVE, &request).await?;
    output.describe(&entry)?;
    Ok(())
}

async fn list(client: &Client, after: Option<String>, output: Output) -> Result<()> {
    let path = match after {
        Some(name) => {
            NAME.validate(&name)?;
            format!("{}?after={name}", route::EGRESS)
        }
        None => route::EGRESS.to_owned(),
    };
    let entries: Vec<Entry> = client.get(&path).await?;
    output.describe(&entries)?;
    Ok(())
}

async fn put(
    client: &Client,
    name: String,
    file: PathBuf,
    expect: Option<PolicyReference>,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    NAME.validate(&name)?;
    let bytes = read_bounded(File::open(file)?, MAX_DEFINITION_BYTES)?;
    let definition: Definition = serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid network definition").with_source(error))?;
    definition.validate()?;
    let request = PutRequest {
        request_id: request.announce("egress", output),
        name,
        expected: expect,
        definition,
    };
    let entry: Entry = client.post(route::EGRESS, &request).await?;
    output.describe(&entry)?;
    Ok(())
}

async fn revoke(
    client: &Client,
    id: EgressGrantId,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = IdempotentRequest {
        request_id: request.announce("egress revocation", output),
    };
    let path = route::egress_grant_revoke(id);
    let grant: Grant = client.post(&path, &request).await?;
    output.describe(&grant)?;
    Ok(())
}

async fn operations(
    client: &Client,
    id: EgressGrantId,
    after: Option<RequestId>,
    state: OperationFilter,
    output: Output,
) -> Result<()> {
    let mut path = format!("{}?state={state}", route::egress_grant_operations(id));
    if let Some(after) = after {
        let _ = write!(path, "&after={after}");
    }

    let page: OperationPage = client.get(&path).await?;
    output.describe(&page)?;
    Ok(())
}

async fn grant(client: &Client, id: EgressGrantId, details: bool, output: Output) -> Result<()> {
    if details {
        let inspection: Inspection = client.get(&route::egress_grant_inspection(id)).await?;
        output.describe(&inspection)?;
    } else {
        let grant: Grant = client.get(&route::egress_grant(id)).await?;
        output.describe(&grant)?;
    }
    Ok(())
}
