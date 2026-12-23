use std::{process::ExitCode, time::Duration};

use capsid_client::{Client, Query};
use capsid_error::{Error, Result};
use capsid_model::{
    Name,
    access::Whoami,
    api::route,
    cluster::Labels,
    keyring::ProjectKey,
    profile::{Summary, Terms},
    project::{
        CreateRequest, Inspection, Limit, Project, RemoveRequest, Transition, UpdateRequest, Usage,
    },
};
use clap::Subcommand;
use serde::Serialize;

use crate::{
    cli::{ConfirmArgs, ProjectTarget, RequestArgs, WaitArgs, parse},
    output::{Output, Table, or_dash},
    profile::LimitArgs,
    wait,
};

// A purge stops every instance of the project and of those below it first.
pub(crate) const PURGE_TIMEOUT: Duration = Duration::from_mins(30);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create a project, or with a path such as `x/acme` one below another: paths start at the caller's own project"
    )]
    Create {
        path: String,

        #[arg(
            long,
            help = "What the project stands for in the platform that makes it, such as `customer` or `team`; Capsid only stores it"
        )]
        kind: Option<Name>,

        #[arg(
            long,
            help = "A profile of the parent whose quota, policy, and ceilings apply. A top-level project gets `default` without one; a project below another lives within its parent's terms"
        )]
        profile: Option<Name>,

        #[arg(
            long = "label",
            value_parser = parse::label,
            help = "A label the provider keeps on the project, such as `customer=acme`"
        )]
        labels: Vec<(String, String)>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the projects the caller sees as a tree, from its own project down")]
    Ls {
        #[arg(
            long,
            help = "List only projects with these labels, as `KEY=VALUE[,KEY=VALUE]`"
        )]
        selector: Option<Labels>,

        #[arg(
            long,
            help = "Levels to show below the top of the listing; 1 shows only the top"
        )]
        depth: Option<usize>,
    },

    #[command(about = "Show a project with its terms")]
    Inspect { target: Option<ProjectTarget> },

    #[command(about = "Show what a project holds of each limit")]
    Usage { target: Option<ProjectTarget> },

    #[command(about = "Change a project's profile, kind, or domains")]
    Set {
        target: ProjectTarget,

        #[arg(
            long,
            conflicts_with = "no_profile",
            help = "The profile whose terms apply to the project"
        )]
        profile: Option<Name>,

        #[arg(
            long,
            help = "Drop the project's own profile, so only its parent's terms apply"
        )]
        no_profile: bool,

        #[arg(
            long,
            conflicts_with = "no_kind",
            help = "What the project stands for in the platform that makes it, such as `customer` or `team`"
        )]
        kind: Option<Name>,

        #[arg(long, help = "Drop the project's kind")]
        no_kind: bool,

        #[arg(
            long = "domain",
            help = "Let the project's routes have this host name and those below it; check first that it's theirs"
        )]
        domains: Vec<String>,

        #[arg(
            long = "remove-domain",
            help = "Take a domain away, and remove the routes that need it"
        )]
        removed_domains: Vec<String>,

        #[arg(long = "label", value_parser = parse::label, value_name = "KEY=VALUE", help = "Set a label; repeat for several")]
        labels: Vec<(String, String)>,

        #[arg(
            long = "unlabel",
            value_name = "KEY",
            help = "Remove a label by its key; repeat for several"
        )]
        unlabels: Vec<String>,
    },

    #[command(
        about = "Lower what the selected project's profile allows: quota limits, budgets, rates, and ceilings. A value above the profile's changes nothing"
    )]
    Restrict {
        #[command(flatten)]
        limits: Box<LimitArgs>,
    },

    #[command(
        about = "Refuse new instances, runs, deploys, and claims in the project and stop what runs; reads still work"
    )]
    Suspend { target: ProjectTarget },

    #[command(about = "Start again what suspension stopped")]
    Resume { target: ProjectTarget },

    #[command(
        about = "Give the project a new data key and reseal its secret values under it in the background"
    )]
    RotateKey { target: ProjectTarget },

    #[command(
        about = "Remove an empty project. With `--purge`, remove everything in it first, which needs `--yes`: the controller stops and removes its instances and its other records, then the project"
    )]
    Rm {
        target: ProjectTarget,

        #[arg(long, help = "Remove everything in the project first")]
        purge: bool,

        #[command(flatten)]
        confirm: ConfirmArgs,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },
}

// The project named on the command line, or the selected one.
pub(crate) async fn current(
    client: &Client,
    target: Option<ProjectTarget>,
) -> Result<ProjectTarget> {
    if let Some(target) = target {
        return Ok(target);
    }

    let whoami: Whoami = client.get(route::WHOAMI).await?;
    whoami
        .project
        .ok_or_else(|| Error::invalid("name a project; every project is selected"))?
        .parse()
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            path,
            kind,
            profile,
            labels,
            request,
        } => {
            let request = CreateRequest {
                request_id: request.announce("project creation", output),
                path,
                kind,
                profile,
                labels: Labels::from_pairs(labels)?,
            };
            let project: Project = client.post(route::PROJECTS, &request).await?;
            show(&project, output)?;
        }
        Command::Ls { selector, depth } => list(client, selector, depth, output).await?,
        Command::Inspect { target } => {
            let inspection = inspection(client, target).await?;
            output.describe(&Inspected::from(&inspection))?;
        }
        Command::Usage { target } => {
            let inspection = inspection(client, target).await?;
            output.describe(&usage(&inspection))?;
        }
        Command::Set {
            target,
            profile,
            no_profile,
            kind,
            no_kind,
            domains,
            removed_domains,
            labels,
            unlabels,
        } => {
            let given = domains.into_iter().map(|domain| (domain, true));
            let taken = removed_domains.into_iter().map(|domain| (domain, false));
            let labels = labels
                .into_iter()
                .map(|(key, value)| (key, Some(value)))
                .chain(unlabels.into_iter().map(|key| (key, None)))
                .collect();
            let request = UpdateRequest {
                profile: change(profile, no_profile),
                kind: change(kind, no_kind),
                domains: given.chain(taken).collect(),
                labels,
            };
            let project: Project = client.post(&route::project(target), &request).await?;
            show(&project, output)?;
        }
        Command::Restrict { limits } => {
            let terms: Terms = client.post(route::RESTRICTION, &limits.update()).await?;
            output.describe(&terms.summary())?;
        }
        Command::Suspend { target } => {
            let transition: Transition = client.post_empty(&route::project_suspend(target)).await?;
            output.describe(&transition)?;
        }
        Command::Resume { target } => {
            let transition: Transition = client.post_empty(&route::project_resume(target)).await?;
            output.describe(&transition)?;
        }
        Command::RotateKey { target } => {
            let key: ProjectKey = client
                .post_empty(&route::project_rotate_key(target))
                .await?;
            output.describe(&key)?;
        }
        Command::Rm {
            target,
            purge,
            confirm,
            wait,
            request,
        } => {
            if purge {
                confirm.require("the project and everything in it")?;
            }

            let request = RemoveRequest {
                request_id: request.announce("project removal", output),
                purge,
            };
            let project: Project = client
                .post(&route::project_remove(target), &request)
                .await?;
            if purge && let Some(timeout) = wait.or(PURGE_TIMEOUT) {
                purged(client, &project, timeout, output).await?;
            }

            show(&project, output)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn show(project: &Project, output: Output) -> Result<()> {
    output.line(project, &project.path)?;
    Ok(())
}

async fn list(
    client: &Client,
    selector: Option<Labels>,
    depth: Option<usize>,
    output: Output,
) -> Result<()> {
    let query = Query::new(route::PROJECTS).with_some("selector", selector);
    let projects = tree(client.get(&query.into_path()).await?, depth);
    let mut table = Table::new("PROJECT\tKIND\tPROFILE\tSTATE");
    let top = projects.iter().map(Project::depth).min().unwrap_or(1);
    for project in &projects {
        let indent = "  ".repeat(project.depth() - top);
        let state = if project.removal.is_some() {
            "removing"
        } else if project.suspension.is_some() {
            "suspended"
        } else {
            "active"
        };
        table.row(format_args!(
            "{indent}{}\t{}\t{}\t{state}",
            project.name,
            or_dash(project.kind.as_ref()),
            or_dash(project.profile.as_ref()),
        ));
    }

    output.table(&projects, table)?;
    Ok(())
}

async fn inspection(client: &Client, target: Option<ProjectTarget>) -> Result<Inspection> {
    let target = current(client, target).await?;
    Ok(client.get(&route::project(target)).await?)
}

// The projects in tree order, each under its parent, down to `depth` levels
// below the shallowest.
fn tree(mut projects: Vec<Project>, depth: Option<usize>) -> Vec<Project> {
    projects.sort_by(|first, second| first.path.split('/').cmp(second.path.split('/')));
    let top = projects.iter().map(Project::depth).min().unwrap_or(1);
    if let Some(depth) = depth {
        projects.retain(|project| project.depth() - top < depth);
    }
    projects
}

// A field `set` changes, or `clear` drops; neither leaves it.
#[expect(
    clippy::option_option,
    reason = "the update request's fields are absent to keep a value and `null` to clear it"
)]
fn change(set: Option<Name>, clear: bool) -> Option<Option<Name>> {
    if clear { Some(None) } else { set.map(Some) }
}

// Waits until the controller has removed a project being purged, printing
// what holds it up whenever that changes. The client is not one of the
// project, whose events end with it.
pub(crate) async fn purged(
    client: &Client,
    project: &Project,
    timeout: Duration,
    output: Output,
) -> Result<()> {
    let path = route::project(project.id);
    let mut shown = None;
    wait::until_changed(
        client,
        timeout,
        async || {
            let Some(inspection) = client.find::<Inspection>(&path).await? else {
                return Ok(Some(()));
            };
            let blocked = inspection
                .project
                .removal
                .and_then(|removal| removal.blocked);
            if blocked != shown {
                if let Some(reason) = &blocked {
                    output.progress(format_args!("waiting: {reason}"));
                }

                shown = blocked;
            }
            Ok(None)
        },
        || {
            format!(
                "project {} is still being removed; see it with `capsid project inspect`",
                project.path
            )
        },
    )
    .await
}

// A project with what applies in it and the layer that set each value.
#[derive(Serialize)]
struct Inspected<'a> {
    project: &'a Project,

    effective: Summary,

    usage: &'a Usage,
}

impl<'a> From<&'a Inspection> for Inspected<'a> {
    fn from(inspection: &'a Inspection) -> Self {
        Self {
            project: &inspection.project,
            effective: inspection.terms.summary(),
            usage: &inspection.usage,
        }
    }
}

#[derive(Serialize)]
struct Used {
    limit: &'static str,

    used: u64,

    #[serde(skip_serializing_if = "Option::is_none")]
    quota: Option<u64>,

    unit: &'static str,
}

fn usage(inspection: &Inspection) -> Vec<Used> {
    Limit::ALL
        .iter()
        .copied()
        .map(|limit| Used {
            limit: limit.as_str(),
            used: inspection.usage.get(limit),
            quota: inspection.terms.limit(limit),
            unit: limit.unit(),
        })
        .collect()
}
