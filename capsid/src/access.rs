use std::{io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    access::{
        ActionPattern, GrantRequest, ObjectKind, ObjectTarget, PutRoleRequest, Relationship,
        RevokeRequest, Role, SubjectTarget,
    },
    api::route,
};
use clap::{Args, Subcommand};

use crate::{cli::RequestArgs, output, profile::owned, token::parse_ttl};

#[derive(Subcommand)]
pub(crate) enum Command {
    // Grants a role on an object: `cluster`, `project`, `project/NAME`, or
    // `KIND/NAME`, such as `instance/web`.
    Grant {
        role: String,

        #[arg(long, default_value = "project")]
        on: ObjectTarget,

        // The subject, such as `token/ci`.
        #[arg(long)]
        to: SubjectTarget,

        // Lifetime such as 30d, 12h, or 90m.
        #[arg(long, value_parser = parse_ttl)]
        ttl: Option<u64>,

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

    // Relationships on one object, held by one subject, or else in the
    // selected project.
    Ls {
        #[arg(long, conflicts_with = "subject")]
        on: Option<ObjectTarget>,

        #[arg(long)]
        subject: Option<SubjectTarget>,
    },
}

// The roles of one owner: a project, whose subtree grants them, or the
// cluster.
#[derive(Args)]
pub(crate) struct RoleArgs {
    // The project that owns the roles, by path from the caller's own; the
    // caller's own project, or the cluster for root, when left out.
    #[arg(long, global = true)]
    owner: Option<String>,

    #[command(subcommand)]
    command: RoleCommand,
}

#[derive(Subcommand)]
enum RoleCommand {
    // Creates or replaces a custom role from action patterns such as
    // `instance.read`, `volume.*`, or `*.output`.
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

fn show(json: bool, relationships: &[Relationship]) -> Result<()> {
    output::show(json, &relationships, |out| {
        writeln!(out, "OBJECT\tROLE\tSUBJECT\tEXPIRES")?;
        for relationship in relationships {
            let object = match (relationship.object.kind, &relationship.object_name) {
                (ObjectKind::Cluster, _) | (_, None) => relationship.object.to_string(),
                (kind, Some(name)) => format!("{kind}/{name}"),
            };
            let subject = match &relationship.subject_name {
                Some(name) => format!("{}/{name}", relationship.subject.kind()),
                None => relationship.subject.to_string(),
            };
            writeln!(
                out,
                "{object}\t{}\t{subject}\t{}",
                relationship.role,
                relationship
                    .expires_at
                    .map_or_else(|| "-".to_owned(), |at| at.timestamp().to_string())
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Grant {
            role,
            on,
            to,
            ttl,
            request,
        } => {
            let request = GrantRequest {
                request_id: request.announce("grant", json),
                role,
                object: on,
                subject: to,
                ttl_ms: ttl,
            };
            let granted: Relationship = client.post(route::ACCESS, &request).await?;
            show(json, &[granted])?;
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
            show(json, &relationships)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run_role(args: RoleArgs, client: &Client, json: bool) -> Result<ExitCode> {
    let owned = |path: String| owned(path, args.owner.as_deref());
    match args.command {
        RoleCommand::Create { name, actions } => {
            let role: Role = client
                .post(
                    &owned(route::ROLES.to_owned()),
                    &PutRoleRequest { name, actions },
                )
                .await?;
            output::describe(json, &role)?;
        }
        RoleCommand::Ls => {
            let roles: Vec<Role> = client.get(&owned(route::ROLES.to_owned())).await?;
            output::show(json, &roles, |out| {
                writeln!(out, "NAME\tACTIONS")?;
                for role in &roles {
                    let actions: Vec<String> =
                        role.actions.iter().map(ToString::to_string).collect();
                    writeln!(out, "{}\t{}", role.name, actions.join(","))?;
                }
                Ok(())
            })?;
        }
        RoleCommand::Inspect { name } => {
            let role: Role = client.get(&owned(route::role(name))).await?;
            output::describe(json, &role)?;
        }
        RoleCommand::Rm { name } => {
            let role: Role = client
                .post(&owned(route::role_remove(name)), &serde_json::json!({}))
                .await?;
            output::describe(json, &role)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
