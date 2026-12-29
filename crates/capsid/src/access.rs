use std::{process::ExitCode, time::Duration};

use capsid_client::{Client, Query};
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    Name,
    access::{
        ActionPattern, GrantRequest, ObjectKind, ObjectTarget, PutRoleRequest, Relationship,
        RevokeRequest, Role, SubjectTarget,
    },
    api::route,
    time::UnixMillis,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, parse},
    output::{Output, Table, joined, or_dash},
    profile::owned,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Grant a role on an object: `cluster`, `project`, `project/NAME`, or `KIND/NAME`, such as `instance/web`"
    )]
    Grant {
        role: Name,

        #[arg(
            long,
            default_value = "project",
            help = "What the role is on: `cluster`, `project`, `project/NAME`, or `KIND/NAME`"
        )]
        on: ObjectTarget,

        #[arg(long, help = "The subject, such as `token/ci` or `ssh/ops/alice`")]
        to: SubjectTarget,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "Lifetime with a unit, such as 30d, 12h, or 90m"
        )]
        ttl: Option<Duration>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Take a role on an object from a subject")]
    Revoke {
        role: Name,

        #[arg(
            long,
            default_value = "project",
            help = "What the role is on: `cluster`, `project`, `project/NAME`, or `KIND/NAME`"
        )]
        on: ObjectTarget,

        #[arg(long, help = "Who loses the role")]
        from: SubjectTarget,
    },

    #[command(
        about = "List the relationships on one object, held by one subject, or else in the selected project"
    )]
    Ls {
        #[arg(
            long,
            conflicts_with = "subject",
            help = "What the role is on: `cluster`, `project`, `project/NAME`, or `KIND/NAME`"
        )]
        on: Option<ObjectTarget>,

        #[arg(long, help = "Only the relationships this subject holds")]
        subject: Option<SubjectTarget>,
    },
}

#[derive(Args)]
pub(crate) struct RoleArgs {
    #[arg(
        long,
        global = true,
        help = "The project that owns the roles, by path from the caller's own; the caller's own project, or the cluster for root, when left out"
    )]
    owner: Option<String>,

    #[command(subcommand)]
    command: RoleCommand,
}

#[derive(Subcommand)]
enum RoleCommand {
    #[command(
        about = "Create or replace a custom role from action patterns such as `instance.read`, `volume.*`, or `*.output`"
    )]
    Put {
        name: Name,

        #[arg(
            long = "action",
            required = true,
            value_name = "PATTERN",
            help = "An action the role allows, such as `instance.read`; repeat for several"
        )]
        actions: Vec<ActionPattern>,
    },

    #[command(about = "List the owner's roles")]
    Ls,

    #[command(about = "Show a role with its actions")]
    Inspect { name: Name },

    #[command(about = "Remove a custom role")]
    Rm { name: Name },
}

fn show(output: Output, relationships: &[Relationship]) -> Result<()> {
    let mut table = Table::new("OBJECT\tROLE\tSUBJECT\tEXPIRES");
    for relationship in relationships {
        let object = match (relationship.object.kind, &relationship.object_name) {
            (ObjectKind::Cluster, _) | (_, None) => relationship.object.to_string(),
            (kind, Some(name)) => format!("{kind}/{name}"),
        };
        let subject = match &relationship.subject_name {
            Some(name) => format!("{}/{name}", relationship.subject.kind()),
            None => relationship.subject.to_string(),
        };
        table.row(format_args!(
            "{object}\t{}\t{subject}\t{}",
            relationship.role,
            or_dash(relationship.expires_at.map(UnixMillis::timestamp))
        ));
    }

    output.table(&relationships, table)?;
    Ok(())
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Grant {
            role,
            on,
            to,
            ttl,
            request,
        } => {
            let request = GrantRequest {
                request_id: request.announce("grant creation", output),
                role,
                object: on,
                subject: to,
                ttl_ms: ttl.map(millis),
            };
            let granted: Relationship = client.post(route::ACCESS, &request).await?;
            show(output, &[granted])?;
        }
        Command::Revoke { role, on, from } => {
            let request = RevokeRequest {
                role,
                object: on,
                subject: from,
            };
            client.notify(route::ACCESS_REVOKE, &request).await?;
            output.line(
                &request,
                format_args!(
                    "{} on {} from {}",
                    request.role, request.object, request.subject
                ),
            )?;
        }
        Command::Ls { on, subject } => {
            let query = Query::new(route::ACCESS)
                .with_some("object", on)
                .with_some("subject", subject);
            let relationships: Vec<Relationship> = client.get(&query.into_path()).await?;
            show(output, &relationships)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run_role(args: RoleArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let owned = |path: String| owned(path, args.owner.as_deref());
    match args.command {
        RoleCommand::Put { name, actions } => {
            let role: Role = client
                .post(&owned(route::role(name)), &PutRoleRequest { actions })
                .await?;
            output.line(&role, &role.name)?;
        }
        RoleCommand::Ls => {
            let roles: Vec<Role> = client.get(&owned(route::ROLES.to_owned())).await?;
            let mut table = Table::new("NAME\tACTIONS");
            for role in &roles {
                table.row(format_args!("{}\t{}", role.name, joined(&role.actions)));
            }

            output.table(&roles, table)?;
        }
        RoleCommand::Inspect { name } => {
            let role: Role = client.get(&owned(route::role(name))).await?;
            output.describe(&role)?;
        }
        RoleCommand::Rm { name } => {
            let role: Role = client.post_empty(&owned(route::role_remove(name))).await?;
            output.line(&role, &role.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
