//! Local warm sandbox pools and disposable exclusive leases.

use std::{
    fs::File,
    io,
    io::{Read as _, Write as _},
    path::PathBuf,
};

use cell::{
    client::Client,
    domain::{AttemptId, RequestId},
    pool::{self, Claim, ClaimState},
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Accept a local pool declaration and start filling it in the background.
    Create {
        file: PathBuf,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// List retained active pools and their capacity settings.
    Ls,
    /// Inspect source ownership, members, live claims, and admission waits.
    Inspect { target: String },
    /// Refuse new claims and stop replenishment while preserving active leases.
    Pause {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Resume claims and replenishment, clearing failure backoff.
    Resume {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Change capacity while preserving existing leases.
    Resize {
        target: String,
        #[arg(long)]
        ready: u16,
        #[arg(long)]
        max_total: u16,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Remove the pool after leases finish, or explicitly terminate them now.
    Rm {
        target: String,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Claim a ready sandbox. Default output is its instance ID for existing commands.
    Claim {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        lease_seconds: Option<u64>,
        #[arg(long, default_value_t = 0)]
        wait_seconds: u64,
        #[arg(long)]
        json: bool,
    },
    /// Retrieve a lease by immutable identity or original claim request ID.
    Lease { target: String },
    /// Release and destroy a claimed sandbox. Repeating release is safe.
    Release {
        target: String,
        #[arg(long)]
        expected_attempt: Option<AttemptId>,
    },
    /// Cancel an uncommitted claim. A committed lease requires explicit release.
    Cancel { target: String },
}

fn pool_path(target: &str) -> io::Result<String> {
    cell::domain::validate_instance_selector(target)?;
    Ok(format!("/v1/pools/{target}"))
}
fn claim_path(target: &str) -> io::Result<String> {
    let _: RequestId = target.parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "lease selector must be a lease or request UUID",
        )
    })?;
    Ok(format!("/v1/pool-claims/{target}"))
}
async fn mutate(
    client: &Client,
    target: &str,
    request_id: Option<RequestId>,
    change: pool::Change,
) -> io::Result<()> {
    let request = pool::MutationRequest {
        request_id: request_id.unwrap_or_default(),
        change,
    };
    eprintln!("Pool request: {}", request.request_id);
    let result: pool::Record = client
        .post(&format!("{}/mutate", pool_path(target)?), &request)
        .await?;
    crate::print_json(&result)
}
fn millis(seconds: u64) -> io::Result<u64> {
    seconds
        .checked_mul(1000)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "duration is too large"))
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<()> {
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("sandbox_pool_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(pool::VERSION))
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "selected daemon does not support local warm sandbox pools",
        ));
    }
    match command {
        Commands::Create { file, request_id } => {
            let mut bytes = Vec::new();
            File::open(&file)?.take(65_537).read_to_end(&mut bytes)?;
            if bytes.len() > 65_536 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "pool declaration exceeds 64 KiB",
                ));
            }
            let text = std::str::from_utf8(&bytes).map_err(io::Error::other)?;
            let spec: pool::Spec = toml::from_str(text).map_err(io::Error::other)?;
            spec.validate()?;
            let request = pool::CreateRequest {
                request_id: request_id.unwrap_or_default(),
                spec,
            };
            eprintln!("Pool request: {}", request.request_id);
            let result: pool::Inspection = client.post("/v1/pools", &request).await?;
            crate::print_json(&result)
        }
        Commands::Ls => {
            let result: Vec<pool::Record> = client.get("/v1/pools").await?;
            crate::print_json(&result)
        }
        Commands::Inspect { target } => {
            let result: pool::Inspection = client.get(&pool_path(&target)?).await?;
            crate::print_json(&result)
        }
        Commands::Pause { target, request_id } => {
            mutate(client, &target, request_id, pool::Change::Pause).await
        }
        Commands::Resume { target, request_id } => {
            mutate(client, &target, request_id, pool::Change::Resume).await
        }
        Commands::Resize {
            target,
            ready,
            max_total,
            request_id,
        } => {
            mutate(
                client,
                &target,
                request_id,
                pool::Change::Capacity { ready, max_total },
            )
            .await
        }
        Commands::Rm {
            target,
            force,
            request_id,
        } => mutate(client, &target, request_id, pool::Change::Remove { force }).await,
        Commands::Claim {
            target,
            request_id,
            lease_seconds,
            wait_seconds,
            json,
        } => {
            let request = pool::ClaimRequest {
                request_id: request_id.unwrap_or_default(),
                lease_ms: lease_seconds.map(millis).transpose()?,
                wait_ms: millis(wait_seconds)?,
            };
            eprintln!("Claim request: {}", request.request_id);
            let result: Claim = client
                .post(&format!("{}/claim", pool_path(&target)?), &request)
                .await?;
            eprintln!("Lease: {}", result.id);
            if json {
                crate::print_json(&result)?;
            }
            match result.state {
                ClaimState::Active { selection } => {
                    if !json {
                        writeln!(crate::output::stdout(), "{}", selection.instance)?;
                    }
                    Ok(())
                }
                ClaimState::Ended { reason, .. } => {
                    Err(io::Error::other(format!("claim ended: {reason:?}")))
                }
                ClaimState::Retiring { reason, .. } => {
                    Err(io::Error::other(format!("claim is retiring: {reason:?}")))
                }
                _ => Err(io::Error::other(
                    "claim remains pending; inspect its request ID",
                )),
            }
        }
        Commands::Lease { target } => {
            let result: Claim = client.get(&claim_path(&target)?).await?;
            crate::print_json(&result)
        }
        Commands::Release {
            target,
            expected_attempt,
        } => {
            let path = claim_path(&target)?;
            let result: Claim = client.get(&path).await?;
            let selection = match &result.state {
                ClaimState::Active { selection }
                | ClaimState::Reserved { selection }
                | ClaimState::Retiring { selection, .. } => Some(selection),
                ClaimState::Ended { selection, .. } => selection.as_ref(),
                ClaimState::Waiting { .. } => None,
            };
            let captured = selection.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "claim has no selected member; cancel it instead",
                )
            })?;
            let input = serde_json::json!({"expected_attempt":expected_attempt.unwrap_or(captured.attempt)});
            let released: Claim = client.post(&format!("{path}/release"), &input).await?;
            crate::print_json(&released)
        }
        Commands::Cancel { target } => {
            let result: Claim = client
                .post(&format!("{}/cancel", claim_path(&target)?), &())
                .await?;
            crate::print_json(&result)
        }
    }
}
