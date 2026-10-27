//! Job groups use the selected controller without a client-side execution queue.

use std::io;
use std::num::NonZeroU16;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use cell::client::Client;
use cell::domain::RequestId;
use cell::job_group::{
    CreateRequest, Group, Inspection, MutationRequest, Progress, Spec, SubmitRequest,
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Create an empty queue with an immutable simultaneous-execution limit.
    Create {
        name: String,
        #[arg(long)]
        concurrency: NonZeroU16,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// Accept a new ordinary job from TOML without waiting for its execution.
    Submit {
        target: String,
        file: PathBuf,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// List groups that still own their names.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect member identities, admission, individual results, and uncertainty.
    Inspect { target: String },
    /// Wait for the currently selected member runs without launching new work.
    Wait {
        target: String,
        #[arg(long,default_value_t=300,value_parser=clap::value_parser!(u64).range(1..=86400))]
        timeout_seconds: u64,
        #[arg(long)]
        json: bool,
    },
    /// Persist cancellation; queued members never launch and active members stop.
    Cancel {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// Remove inactive members and release the name after confirmed cleanup.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
}

fn path(target: &str) -> io::Result<String> {
    cell::domain::validate_instance_selector(target)?;
    Ok(format!("/v1/job-groups/{target}"))
}

fn display(inspection: &Inspection, json: bool) -> io::Result<()> {
    if json {
        crate::print_json(inspection)
    } else {
        use std::io::Write as _;
        writeln!(
            crate::output::stdout(),
            "{} {} {:?}: {}/{} occupied, {} queued, {} members",
            inspection.group.id,
            inspection.group.spec.name,
            inspection.progress,
            inspection.occupied,
            inspection.group.spec.concurrency,
            inspection.queued,
            inspection.members.len()
        )
    }
}

fn request_id(value: Option<RequestId>, json: bool) -> RequestId {
    let id = value.unwrap_or_default();
    if !json {
        eprintln!("Job-group request: {id}");
    }
    id
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("job_group_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(cell::job_group::VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support finite job groups",
        ));
    }
    match command {
        Commands::Create {
            name,
            concurrency,
            request_id: id,
            json,
        } => {
            let spec = Spec { name, concurrency };
            spec.validate()?;
            let response: Inspection = client
                .post(
                    "/v1/job-groups",
                    &CreateRequest {
                        request_id: request_id(id, json),
                        spec,
                    },
                )
                .await?;
            display(&response, json)?;
        }
        Commands::Submit {
            target,
            file,
            request_id: id,
            json,
        } => {
            let spec = crate::workload::read_spec(&file)?;
            crate::workload::require_source(&health, &spec)?;
            if !spec.secret_environment.is_empty() {
                crate::secret::require_environment_support(client).await?;
            }
            let response: cell::workload::Inspection = client
                .post(
                    &format!("{}/submit", path(&target)?),
                    &SubmitRequest {
                        request_id: request_id(id, json),
                        spec,
                    },
                )
                .await?;
            if json {
                crate::print_json(&response)?;
            } else {
                use std::io::Write as _;
                writeln!(
                    crate::output::stdout(),
                    "{} {} accepted",
                    response.workload.id,
                    response.workload.name
                )?;
            }
        }
        Commands::Ls { json } => {
            let groups: Vec<Group> = client.get("/v1/job-groups").await?;
            if json {
                crate::print_json(&groups)?;
            } else {
                use std::io::Write as _;
                let mut output = crate::output::stdout().lock();
                writeln!(output, "ID\tNAME\tLIMIT\tSTATE")?;
                for group in groups {
                    writeln!(
                        output,
                        "{}\t{}\t{}\t{:?}",
                        group.id, group.spec.name, group.spec.concurrency, group.state
                    )?;
                }
            }
        }
        Commands::Inspect { target } => {
            let response: Inspection = client.get(&path(&target)?).await?;
            crate::print_json(&response)?;
        }
        Commands::Wait {
            target,
            timeout_seconds,
            json,
        } => {
            let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
            loop {
                let response: Inspection = client.get(&path(&target)?).await?;
                let code = match response.progress {
                    Progress::Succeeded | Progress::Removed => Some(0),
                    Progress::Failed => Some(1),
                    Progress::Cancelled => Some(130),
                    Progress::Unknown => Some(125),
                    Progress::Pending => None,
                };
                if let Some(code) = code {
                    display(&response, json)?;
                    return Ok(ExitCode::from(code));
                }
                if Instant::now() >= deadline {
                    display(&response, json)?;
                    eprintln!(
                        "job-group wait timed out; accepted execution and queue remain unchanged"
                    );
                    return Ok(ExitCode::from(124));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Commands::Cancel {
            target,
            request_id: id,
            json,
        } => {
            let response: Inspection = client
                .post(
                    &format!("{}/cancel", path(&target)?),
                    &MutationRequest {
                        request_id: request_id(id, json),
                    },
                )
                .await?;
            display(&response, json)?;
        }
        Commands::Rm {
            target,
            request_id: id,
            json,
        } => {
            let response: Inspection = client
                .post(
                    &format!("{}/remove", path(&target)?),
                    &MutationRequest {
                        request_id: request_id(id, json),
                    },
                )
                .await?;
            display(&response, json)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
