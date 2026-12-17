use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    access::{
        ActionPattern, GrantRequest, ObjectKind, ObjectTarget, PutRoleRequest, Relationship,
        RevokeRequest, Role, SubjectTarget,
    },
    api::route,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, parse},
    output::{Output, Table},
    profile::owned,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Grants a role on an object: `cluster`, `project`, `project/NAME`, or `KIND/NAME`, such as `instance/web`"
    )]
    Grant {
        role: String,

        #[arg(long, default_value = "project")]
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

    Revoke {
        role: String,

        #[arg(long, default_value = "project")]
        on: ObjectTarget,

        #[arg(long)]
        from: SubjectTarget,
    },

    #[command(
        about = "Relationships on one object, held by one subject, or else in the selected project"
    )]
    Ls {
        #[arg(long, conflicts_with = "subject")]
        on: Option<ObjectTarget>,

        #[arg(long)]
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
        about = "Creates or replaces a custom role from action patterns such as `instance.read`, `volume.*`, or `*.output`"
    )]
    Create {
        name: String,

        #[arg(long = "action", required = true)]
        actions: Vec<ActionPattern>,
    },

    Ls,

    Inspect {
        name: String,
    },

    Rm {
        name: String,
    },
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
            relationship
                .expires_at
                .map_or_else(|| "-".to_owned(), |at| at.timestamp().clone())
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
                request_id: request.announce("grant", output),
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
            client.post::<_, ()>(route::ACCESS_REVOKE, &request).await?;
        }
        Command::Ls { on, subject } => {
            let path = match (on, subject) {
                (Some(on), _) => format!("{}?object={on}", route::ACCESS),
                (None, Some(subject)) => format!("{}?subject={subject}", route::ACCESS),
                (None, None) => route::ACCESS.to_owned(),
            };
            let relationships: Vec<Relationship> = client.get(&path).await?;
            show(output, &relationships)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run_role(args: RoleArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let owned = |path: String| owned(path, args.owner.as_deref());
    match args.command {
        RoleCommand::Create { name, actions } => {
            let role: Role = client
                .post(
                    &owned(route::ROLES.to_owned()),
                    &PutRoleRequest { name, actions },
                )
                .await?;
            output.describe(&role)?;
        }
        RoleCommand::Ls => {
            let roles: Vec<Role> = client.get(&owned(route::ROLES.to_owned())).await?;
            let mut table = Table::new("NAME\tACTIONS");
            for role in &roles {
                let actions: Vec<String> = role.actions.iter().map(ToString::to_string).collect();
                table.row(format_args!("{}\t{}", role.name, actions.join(",")));
            }

            output.table(&roles, table)?;
        }
        RoleCommand::Inspect { name } => {
            let role: Role = client.get(&owned(route::role(name))).await?;
            output.describe(&role)?;
        }
        RoleCommand::Rm { name } => {
            let role: Role = client.post_empty(&owned(route::role_remove(name))).await?;
            output.describe(&role)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
