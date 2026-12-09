use std::process::ExitCode;

use capsid_client::Client;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, IdempotentRequest, WorkspaceAttachmentId,
    api::route,
    workspace::{
        Access, AttachRequest, Attachment, CreateRequest, DetachMode, DetachRequest, Inspection,
        Quota, Workspace,
    },
};
use capsid_protocol::workspace::validate_target;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, Selector, TargetArgs},
    output::Output,
};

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
        workspace: Selector,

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
        } => create(client, name, storage, size_mib, inodes, request, output).await?,
        Command::Ls => {
            let values: Vec<Workspace> = client.get(route::WORKSPACES).await?;
            output.describe(&values)?;
        }
        Command::Inspect(args) => {
            let value: Inspection = client.get(&route::workspace(&args.target)).await?;
            output.describe(&value)?;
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
                instance,
                expected_attempt: attempt,
                target,
                access: if write {
                    Access::ReadWrite
                } else {
                    Access::ReadOnly
                },
            };
            attach(client, &workspace, &request, output).await?;
        }
        Command::Attachment { id } => {
            let value: Attachment = client.get(&route::workspace_attachment(id)).await?;
            output.describe(&value)?;
        }
        Command::Detach {
            id,
            revoke,
            request,
        } => detach(client, id, revoke, request, output).await?,
        Command::Rm { target, request } => remove(client, &target, request, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn remove(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = IdempotentRequest {
        request_id: request.announce("workspace removal", output),
    };
    let path = route::workspace_remove(target);
    let value: Workspace = client.post(&path, &request).await?;
    output.describe(&value)?;
    Ok(())
}

async fn detach(
    client: &Client,
    id: WorkspaceAttachmentId,
    revoke: bool,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = DetachRequest {
        request_id: request.announce("workspace detachment", output),
        mode: if revoke {
            DetachMode::Revoke
        } else {
            DetachMode::Graceful
        },
    };
    let path = route::workspace_detach(id);
    let value: Attachment = client.post(&path, &request).await?;
    output.describe(&value)?;
    Ok(())
}

async fn attach(
    client: &Client,
    workspace: &Selector,
    request: &AttachRequest,
    output: Output,
) -> Result<()> {
    let path = route::workspace_attach(workspace);
    let value: Attachment = client.post(&path, request).await?;
    output.describe(&value)?;
    Ok(())
}

async fn create(
    client: &Client,
    name: String,
    storage: String,
    size_mib: u64,
    inodes: u64,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let bytes = size_mib
        .checked_mul(MIB)
        .ok_or_else(|| Error::invalid("workspace size overflows"))?;
    let quota = Quota { bytes, inodes };
    quota.validate()?;
    let request = CreateRequest {
        request_id: request.announce("workspace", output),
        name: name.parse()?,
        storage,
        quota,
    };
    let value: Workspace = client.post(route::WORKSPACES, &request).await?;
    output.describe(&value)?;
    Ok(())
}
