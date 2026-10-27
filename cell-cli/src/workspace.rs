//! Shared-workspace allocation and attachment intent on the selected controller.

use std::io;
use std::process::ExitCode;

use cell::client::Client;
use cell::domain::{AttemptId, RequestId, WorkspaceAttachmentId};
use cell::workspace::{self, Access, Attachment, DetachMode, Quota, Workspace};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Reserve a retained workspace and its storage quota.
    Create {
        name: String,
        /// Storage instance with an ext4-quota volume at /storage.
        #[arg(long)]
        storage: String,
        /// Hard limit in MiB, excluding reserved service metadata.
        #[arg(long, default_value_t = 4)]
        size_mib: u64,
        #[arg(long, default_value_t = 1024)]
        inodes: u64,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// List workspace allocations and materialization states.
    Ls,
    /// Inspect persistent allocation and protected attachment references.
    Inspect { target: String },
    /// Attach dynamically to a specific execution; readers are the default.
    Attach {
        workspace: String,
        #[arg(long)]
        instance: String,
        #[arg(long)]
        attempt: AttemptId,
        #[arg(long)]
        target: String,
        /// Request the workspace's single writer grant.
        #[arg(long)]
        write: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Inspect a logical attachment and its current execution grant.
    Attachment { id: WorkspaceAttachmentId },
    /// Detach while retaining workspace files. Busy mounts remain visible.
    Detach {
        id: WorkspaceAttachmentId,
        /// Deny server operations before attempting guest cleanup.
        #[arg(long)]
        revoke: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Delete files after all protected references are released.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

fn path(target: &str) -> io::Result<String> {
    cell::volume::validate_selector(target)?;
    Ok(format!("/v1/workspaces/{target}"))
}

fn request(id: Option<RequestId>) -> RequestId {
    let id = id.unwrap_or_default();
    eprintln!("workspace request {id}");
    id
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    match command {
        Commands::Create {
            name,
            storage,
            size_mib,
            inodes,
            request_id,
        } => {
            let bytes = size_mib
                .checked_mul(1024 * 1024)
                .ok_or_else(|| io::Error::other("workspace size overflows"))?;
            let quota = Quota { bytes, inodes };
            quota.validate()?;
            let value: Workspace = client
                .post(
                    "/v1/workspaces",
                    &workspace::CreateRequest {
                        request_id: request(request_id),
                        name,
                        storage,
                        quota,
                    },
                )
                .await?;
            super::print_json(&value)?;
        }
        Commands::Ls => super::print_json(&client.get::<Vec<Workspace>>("/v1/workspaces").await?)?,
        Commands::Inspect { target } => {
            super::print_json(&client.get::<workspace::Inspection>(&path(&target)?).await?)?
        }
        Commands::Attach {
            workspace,
            instance,
            attempt,
            target,
            write,
            request_id,
        } => {
            cell_protocol::workspace::validate_target(&target)?;
            let value: Attachment = client
                .post(
                    &format!("{}/attach", path(&workspace)?),
                    &workspace::AttachRequest {
                        request_id: request(request_id),
                        instance,
                        expected_attempt: attempt,
                        target,
                        access: if write {
                            Access::ReadWrite
                        } else {
                            Access::ReadOnly
                        },
                    },
                )
                .await?;
            super::print_json(&value)?;
        }
        Commands::Attachment { id } => super::print_json(
            &client
                .get::<Attachment>(&format!("/v1/workspace-attachments/{id}"))
                .await?,
        )?,
        Commands::Detach {
            id,
            revoke,
            request_id,
        } => {
            let value: Attachment = client
                .post(
                    &format!("/v1/workspace-attachments/{id}/detach"),
                    &workspace::DetachRequest {
                        request_id: request(request_id),
                        mode: if revoke {
                            DetachMode::Revoke
                        } else {
                            DetachMode::Graceful
                        },
                    },
                )
                .await?;
            super::print_json(&value)?;
        }
        Commands::Rm { target, request_id } => {
            let value: Workspace = client
                .post(
                    &format!("{}/remove", path(&target)?),
                    &workspace::RemoveRequest {
                        request_id: request(request_id),
                    },
                )
                .await?;
            super::print_json(&value)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
