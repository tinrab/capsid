use std::{
    fs::File,
    io::{self, Read},
    path::PathBuf,
    process::ExitCode,
};

use cell::{
    client::Client,
    domain::{EgressGrantId, EgressPolicy, IdempotentRequest, NAME, PolicyReference, RequestId},
    egress::{
        access::{Definition, Entry, PutRequest, RemoveRequest},
        grants::{Grant, Inspection, OperationFilter, OperationPage},
    },
};
use clap::Subcommand;

use crate::instances;

#[derive(Subcommand)]
pub enum Commands {
    Status {
        target: String,
    },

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
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Put {
        name: String,
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        expect: Option<PolicyReference>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Ls {
        #[arg(long)]
        after: Option<String>,
    },

    Inspect {
        target: String,
    },

    Rm {
        reference: PolicyReference,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

pub async fn selection(client: &Client, selector: &str) -> io::Result<EgressPolicy> {
    let (brokered, selector) = match selector.strip_prefix("brokered:") {
        Some(selector) => (true, selector),
        None => (false, selector),
    };
    let path = if selector.contains(':') {
        let reference: PolicyReference = selector.parse()?;
        format!(
            "/v1/egress/revisions/{}/{}",
            reference.id, reference.revision
        )
    } else {
        NAME.validate(selector)?;
        format!("/v1/egress/names/{selector}")
    };
    let entry: Entry = client.get(&path).await?;
    if !matches!(entry.definition, Definition::Policy(_)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "egress requires a policy, not a broker route",
        ));
    }
    Ok(if brokered {
        EgressPolicy::Brokered(entry.reference)
    } else {
        EgressPolicy::Restricted(entry.reference)
    })
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    match command {
        Commands::Status { target } => {
            let path = instances::instance_path(&target)?;
            let inspection: Inspection = client.get(&format!("{path}/egress")).await?;
            crate::print_json(&inspection)?;
        }
        Commands::Grant { id, details } => {
            if details {
                let inspection: Inspection = client
                    .get(&format!("/v1/egress/grants/{id}/inspection"))
                    .await?;
                crate::print_json(&inspection)?;
            } else {
                let grant: Grant = client.get(&format!("/v1/egress/grants/{id}")).await?;
                crate::print_json(&grant)?;
            }
        }
        Commands::Operations { id, after, state } => {
            let mut path = format!("/v1/egress/grants/{id}/operations?state={state}");
            if let Some(after) = after {
                use std::fmt::Write as _;
                write!(path, "&after={after}").map_err(io::Error::other)?;
            }

            let page: OperationPage = client.get(&path).await?;
            crate::print_json(&page)?;
        }
        Commands::Revoke { id, request_id } => {
            let request_id = request_id.unwrap_or_else(RequestId::new);
            eprintln!("egress revocation request {request_id}");
            let grant: Grant = client
                .post(
                    &format!("/v1/egress/grants/{id}/revoke"),
                    &IdempotentRequest { request_id },
                )
                .await?;
            crate::print_json(&grant)?;
        }
        Commands::Put {
            name,
            file,
            expect,
            request_id,
        } => {
            NAME.validate(&name)?;
            let mut bytes = Vec::new();
            File::open(file)?.take(65_537).read_to_end(&mut bytes)?;
            if bytes.len() > 65_536 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "network definition exceeds 64 KiB",
                ));
            }

            let definition: Definition = serde_json::from_slice(&bytes)?;
            definition.validate()?;
            let request_id = request_id.unwrap_or_else(RequestId::new);
            eprintln!("egress request {request_id}");
            let result: Entry = client
                .post(
                    "/v1/egress",
                    &PutRequest {
                        request_id,
                        name,
                        expected: expect,
                        definition,
                    },
                )
                .await?;
            crate::print_json(&result)?;
        }
        Commands::Ls { after } => {
            if let Some(name) = &after {
                NAME.validate(name)?;
            }

            let path = after.map_or_else(
                || "/v1/egress".to_owned(),
                |after| format!("/v1/egress?after={after}"),
            );
            let entries: Vec<Entry> = client.get(&path).await?;
            crate::print_json(&entries)?;
        }
        Commands::Inspect { target } => {
            let path = if target.contains(':') {
                let reference: PolicyReference = target.parse()?;
                format!(
                    "/v1/egress/revisions/{}/{}",
                    reference.id, reference.revision
                )
            } else {
                NAME.validate(&target)?;
                format!("/v1/egress/names/{target}")
            };
            let entry: Entry = client.get(&path).await?;
            crate::print_json(&entry)?;
        }
        Commands::Rm {
            reference,
            request_id,
        } => {
            let request_id = request_id.unwrap_or_else(RequestId::new);
            eprintln!("egress request {request_id}");
            let entry: Entry = client
                .post(
                    "/v1/egress/remove",
                    &RemoveRequest {
                        request_id,
                        reference,
                    },
                )
                .await?;
            crate::print_json(&entry)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
