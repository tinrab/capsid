use std::process::ExitCode;

use capsid_client::Client;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, IdempotentRequest, Name, Selector, WorkspaceAttachmentId,
    api::route,
    workspace::{
        Access, AttachRequest, Attachment, CreateRequest, DetachMode, DetachRequest, Inspection,
        Quota, State, Workspace,
    },
};
use capsid_protocol::workspace::validate_target;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a workspace in an instance that stores workspaces")]
    Create {
        name: Name,

        #[arg(long)]
        storage: Selector,

        #[arg(long, default_value_t = 4)]
        size_mib: u64,

        #[arg(long, default_value_t = 1024)]
        inodes: u64,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the workspaces")]
    Ls,

    #[command(about = "Show a workspace with its attachments")]
    Inspect(TargetArgs),

    #[command(about = "Attach a workspace to an instance's attempt at a path")]
    Attach {
        workspace: Selector,

        #[arg(long)]
        instance: Selector,

        #[arg(long)]
        attempt: AttemptId,

        #[arg(long)]
        target: String,

        #[arg(long)]
        write: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Show an attachment")]
    Attachment { id: WorkspaceAttachmentId },

    #[command(about = "Detach a workspace once nothing uses it, or at once with --revoke")]
    Detach {
        id: WorkspaceAttachmentId,

        #[arg(long)]
        revoke: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Remove a workspace")]
    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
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
                request_id: request.announce("workspace creation", output),
                name,
                storage: storage.into(),
                quota,
            };
            let workspace: Workspace = client.post(route::WORKSPACES, &request).await?;
            output.line(&workspace, &workspace.name)?;
        }
        Command::Ls => {
            let workspaces: Vec<Workspace> = client.get(route::WORKSPACES).await?;
            let mut table =
                Table::listing(client, "NAME\tSTATE\tSTORAGE\tSIZE MIB\tINODES").await?;
            for workspace in &workspaces {
                table.project_row(
                    workspace.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        workspace.name,
                        state(workspace),
                        workspace.storage,
                        workspace.quota.bytes / MIB,
                        workspace.quota.inodes
                    ),
                );
            }

            output.table(&workspaces, table)?;
        }
        Command::Inspect(args) => {
            let inspection: Inspection = client.get(&route::workspace(&args.target)).await?;
            output.describe(&inspection)?;
        }
        Command::Attach {
            workspace,
            instance,
            attempt,
            target,
            write,
            request,
        } => {
            validate_target(&target)?;
            let request = AttachRequest {
                request_id: request.announce("workspace attachment", output),
                instance: instance.into(),
                expected_attempt: attempt,
                target,
                access: if write {
                    Access::ReadWrite
                } else {
                    Access::ReadOnly
                },
            };
            let path = route::workspace_attach(&workspace);
            let attachment: Attachment = client.post(&path, &request).await?;
            output.describe(&attachment)?;
        }
        Command::Attachment { id } => {
            let attachment: Attachment = client.get(&route::workspace_attachment(id)).await?;
            output.describe(&attachment)?;
        }
        Command::Detach {
            id,
            revoke,
            request,
        } => {
            let request = DetachRequest {
                request_id: request.announce("workspace detachment", output),
                mode: if revoke {
                    DetachMode::Revoke
                } else {
                    DetachMode::Graceful
                },
            };
            let attachment: Attachment =
                client.post(&route::workspace_detach(id), &request).await?;
            output.line(&attachment, attachment.id)?;
        }
        Command::Rm { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("workspace removal", output),
            };
            let workspace: Workspace = client
                .post(&route::workspace_remove(&target), &request)
                .await?;
            output.line(&workspace, &workspace.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn state(workspace: &Workspace) -> &'static str {
    match workspace.state {
        State::Creating if workspace.blocked.is_some() => "blocked",
        State::Creating => "creating",
        State::Ready => "ready",
        State::Deleting { .. } => "deleting",
        State::Removed { .. } => "removed",
    }
}
