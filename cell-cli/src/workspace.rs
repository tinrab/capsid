use std::process::ExitCode;

use cell::{
    client::Client,
    error::{Error, Result},
};
use cell_model::{
    AttemptId, IdempotentRequest, RequestId, WorkspaceAttachmentId,
    api::route,
    workspace::{
        Access, AttachRequest, Attachment, CreateRequest, DetachMode, DetachRequest, Inspection,
        Quota, Workspace,
    },
};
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
        } => create(client, name, storage, size_mib, inodes, request, json).await?,
        Command::Ls => {
            let values: Vec<Workspace> = client.get(route::WORKSPACES).await?;
            output::print_json(&values)?;
        }
        Command::Inspect(args) => {
            let value: Inspection = client
                .get(&route::workspace(route::selector(&args.target)?))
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
            let access = if write {
                Access::ReadWrite
            } else {
                Access::ReadOnly
            };
            let request_id = request.announce("workspace attachment", json);
            attach(
                client, workspace, instance, attempt, target, access, request_id,
            )
            .await?;
        }
        Command::Attachment { id } => {
            let value: Attachment = client.get(&route::workspace_attachment(id)).await?;
            output::print_json(&value)?;
        }
        Command::Detach {
            id,
            revoke,
            request,
        } => detach(client, id, revoke, request, json).await?,
        Command::Rm { target, request } => remove(client, target, request, json).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn remove(client: &Client, target: String, request: RequestArgs, json: bool) -> Result<()> {
    let request = IdempotentRequest {
        request_id: request.announce("workspace removal", json),
    };
    let path = route::workspace_remove(route::selector(&target)?);
    let value: Workspace = client.post(&path, &request).await?;
    output::print_json(&value)?;
    Ok(())
}

async fn detach(
    client: &Client,
    id: WorkspaceAttachmentId,
    revoke: bool,
    request: RequestArgs,
    json: bool,
) -> Result<()> {
    let request = DetachRequest {
        request_id: request.announce("workspace detachment", json),
        mode: if revoke {
            DetachMode::Revoke
        } else {
            DetachMode::Graceful
        },
    };
    let path = route::workspace_detach(id);
    let value: Attachment = client.post(&path, &request).await?;
    output::print_json(&value)?;
    Ok(())
}

async fn attach(
    client: &Client,
    workspace: String,
    instance: String,
    attempt: AttemptId,
    target: String,
    access: Access,
    request_id: RequestId,
) -> Result<()> {
    cell_protocol::workspace::validate_target(&target)?;
    let request = AttachRequest {
        request_id,
        instance,
        expected_attempt: attempt,
        target,
        access,
    };
    let path = route::workspace_attach(route::selector(&workspace)?);
    let value: Attachment = client.post(&path, &request).await?;
    output::print_json(&value)?;
    Ok(())
}

async fn create(
    client: &Client,
    name: String,
    storage: String,
    size_mib: u64,
    inodes: u64,
    request: RequestArgs,
    json: bool,
) -> Result<()> {
    let bytes = size_mib
        .checked_mul(MIB)
        .ok_or_else(|| Error::invalid("workspace size overflows"))?;
    let quota = Quota { bytes, inodes };
    quota.validate()?;
    let request = CreateRequest {
        request_id: request.announce("workspace", json),
        name: name.parse()?,
        storage,
        quota,
    };
    let value: Workspace = client.post(route::WORKSPACES, &request).await?;
    output::print_json(&value)?;
    Ok(())
}
