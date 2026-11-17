use std::process::ExitCode;

use cell::{
    client::{Client, route},
    error::{Error, Result},
    workspace::{
        Access, AttachRequest, Attachment, CreateRequest, DetachMode, DetachRequest, Inspection,
        Quota, Workspace,
    },
};
use cell_model::{AttemptId, IdempotentRequest, WorkspaceAttachmentId};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
};

const MIB: u64 = 1024 * 1024;

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[arg(long)]
        storage: String,

        #[arg(long, default_value_t = 4)]
        size_mib: u64,

        #[arg(long, default_value_t = 1024)]
        inodes: u64,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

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

        #[command(flatten)]
        request: RequestArgs,
    },

    Attachment {
        id: WorkspaceAttachmentId,
    },

    Detach {
        id: WorkspaceAttachmentId,

        #[arg(long)]
        revoke: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(client: &Client, command: Command, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            storage,
            size_mib,
            inodes,
            request,
        } => {
            let bytes = size_mib
                .checked_mul(MIB)
                .ok_or_else(|| Error::invalid("workspace size overflows"))?;
            let quota = Quota { bytes, inodes };
            quota.validate()?;
            let request = CreateRequest {
                request_id: request.announce("workspace", json),
                name,
                storage,
                quota,
            };
            let value: Workspace = client.post(route::WORKSPACES, &request).await?;
            output::print_json(&value)?;
        }
        Command::Ls => {
            let values: Vec<Workspace> = client.get(route::WORKSPACES).await?;
            output::print_json(&values)?;
        }
        Command::Inspect(args) => {
            let value: Inspection = client
                .get(&route::select(route::WORKSPACES, &args.target)?)
                .await?;
            output::print_json(&value)?;
        }
        Command::Attach {
            workspace,
            instance,
            attempt,
            target,
            write,
            request,
        } => {
            cell_protocol::workspace::validate_target(&target)?;
            let request = AttachRequest {
                request_id: request.announce("workspace attachment", json),
                instance,
                expected_attempt: attempt,
                target,
                access: if write {
                    Access::ReadWrite
                } else {
                    Access::ReadOnly
                },
            };
            let path = format!("{}/attach", route::select(route::WORKSPACES, &workspace)?);
            let value: Attachment = client.post(&path, &request).await?;
            output::print_json(&value)?;
        }
        Command::Attachment { id } => {
            let value: Attachment = client
                .get(&route::item(route::WORKSPACE_ATTACHMENTS, id))
                .await?;
            output::print_json(&value)?;
        }
        Command::Detach {
            id,
            revoke,
            request,
        } => {
            let request = DetachRequest {
                request_id: request.announce("workspace detachment", json),
                mode: if revoke {
                    DetachMode::Revoke
                } else {
                    DetachMode::Graceful
                },
            };
            let path = format!("{}/detach", route::item(route::WORKSPACE_ATTACHMENTS, id));
            let value: Attachment = client.post(&path, &request).await?;
            output::print_json(&value)?;
        }
        Command::Rm { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("workspace removal", json),
            };
            let path = format!("{}/remove", route::select(route::WORKSPACES, &target)?);
            let value: Workspace = client.post(&path, &request).await?;
            output::print_json(&value)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
