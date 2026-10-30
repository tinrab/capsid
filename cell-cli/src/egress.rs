//! Restricted-network catalogue administration; upstream values stay in secrets.

use std::io::{self, Read};
use std::path::PathBuf;
use std::process::ExitCode;

use cell::client::Client;
use cell::domain::{EgressGrantId, RequestId};
use cell::egress::EgressPolicy;
use cell::egress::access::{self, Definition, Entry, PutRequest, Reference, RemoveRequest};
use cell::egress::grants::{Grant, Inspection, OperationFilter, OperationPage, RevokeRequest};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Inspect the current attempt's grant by instance name or ID.
    Status { target: String },
    /// Inspect an execution grant, including charged usage and pending handlers.
    Grant {
        id: EgressGrantId,
        /// Include pinned policy/routes, remaining allowances, and outstanding cleanup.
        #[arg(long)]
        details: bool,
    },
    /// List at most 64 retained operations in ID order, including uncertain outcomes.
    Operations {
        id: EgressGrantId,
        #[arg(long)]
        after: Option<RequestId>,
        #[arg(long, default_value = "all", value_name = "all|open|closed|uncertain")]
        state: OperationFilter,
    },
    /// Revoke an execution grant permanently without changing its policy revision.
    Revoke {
        id: EgressGrantId,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Publish a policy or broker JSON definition; updates require --expect.
    Put {
        name: String,
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        expect: Option<Reference>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// List at most 64 current entries. Use the last name as --after to continue.
    Ls {
        #[arg(long)]
        after: Option<String>,
    },
    /// Inspect a current name or immutable UUID:REVISION, including removed pins.
    Inspect { target: String },
    /// Remove an exact current revision's name; this does not revoke grants.
    Rm {
        reference: Reference,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

/// Pin a policy by name or `UUID:REVISION`. A `brokered:` prefix keeps public
/// access and adds the policy's broker routes; otherwise egress is restricted.
pub async fn selection(client: &Client, selector: &str) -> io::Result<EgressPolicy> {
    let (brokered, selector) = match selector.strip_prefix("brokered:") {
        Some(selector) => (true, selector),
        None => (false, selector),
    };
    let path = if selector.contains(':') {
        let reference: Reference = selector.parse()?;
        format!(
            "/v1/egress/revisions/{}/{}",
            reference.id, reference.revision
        )
    } else {
        access::validate_name(selector)?;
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
            let path = crate::instances::instance_path(&target)?;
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
            let request_id = request_id.unwrap_or_default();
            eprintln!("egress revocation request {request_id}");
            let grant: Grant = client
                .post(
                    &format!("/v1/egress/grants/{id}/revoke"),
                    &RevokeRequest { request_id },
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
            access::validate_name(&name)?;
            let mut bytes = Vec::new();
            std::fs::File::open(file)?
                .take(65_537)
                .read_to_end(&mut bytes)?;
            if bytes.len() > 65_536 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "network definition exceeds 64 KiB",
                ));
            }
            let definition: Definition = serde_json::from_slice(&bytes)?;
            definition.validate()?;
            let request_id = request_id.unwrap_or_default();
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
                access::validate_name(name)?;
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
                let reference: Reference = target.parse()?;
                format!(
                    "/v1/egress/revisions/{}/{}",
                    reference.id, reference.revision
                )
            } else {
                access::validate_name(&target)?;
                format!("/v1/egress/names/{target}")
            };
            let entry: Entry = client.get(&path).await?;
            crate::print_json(&entry)?;
        }
        Commands::Rm {
            reference,
            request_id,
        } => {
            let request_id = request_id.unwrap_or_default();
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
