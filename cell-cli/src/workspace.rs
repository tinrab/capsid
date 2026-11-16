use std::{io, process::ExitCode};

use cell::{
    client::Client,
    domain::{AttemptId, RequestId, WorkspaceAttachmentId},
    workspace::{self, Access, Attachment, DetachMode, Quota, Workspace},
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    Create {
        name: String,

        #[arg(long)]
        storage: String,

        #[arg(long, default_value_t = 4)]
        size_mib: u64,
        #[arg(long, default_value_t = 1024)]
        inodes: u64,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Ls,

    Inspect {
        target: String,
    },

    Attach {
        workspace: String,
        #[arg(long)]
        instance: String,
        #[arg(long)]
        attempt: AttemptId,
        #[arg(long)]
        target: String,

        #[arg(long)]
        write: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Attachment {
        id: WorkspaceAttachmentId,
    },

    Detach {
        id: WorkspaceAttachmentId,

        #[arg(long)]
        revoke: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

fn path(target: &str) -> io::Result<String> {
    cell::domain::SELECTOR.validate(target)?;
    Ok(format!("/v1/workspaces/{target}"))
}

fn request(id: Option<RequestId>) -> RequestId {
    let id = id.unwrap_or_else(RequestId::new);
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
                    &cell::domain::IdempotentRequest {
                        request_id: request(request_id),
                    },
                )
                .await?;
            super::print_json(&value)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
