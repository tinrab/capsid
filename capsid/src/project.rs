use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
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
use tokio::time;

use crate::{
    cli::{RequestArgs, parse},
    output::{Output, Table},
    profile::LimitArgs,
};

// How often `project rm --purge --wait` checks the project; the controller
// advances a purge once a second.
const PURGE_INTERVAL: Duration = Duration::from_secs(1);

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
        kind: Option<String>,

        #[arg(
            long,
            help = "A profile of the parent whose quota, policy, and ceilings apply. A top-level project gets `default` without one; a project below another lives within its parent's terms"
        )]
        profile: Option<String>,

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

    Inspect {
        target: Option<String>,
    },

    Usage {
        target: Option<String>,
    },

    Set {
        target: String,

        #[arg(long, conflicts_with = "no_profile")]
        profile: Option<String>,

        #[arg(
            long,
            help = "Drop the project's own profile, so only its parent's terms apply"
        )]
        no_profile: bool,

        #[arg(long, conflicts_with = "no_kind")]
        kind: Option<String>,

        #[arg(long)]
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

        #[arg(long = "label", value_parser = parse::label)]
        labels: Vec<(String, String)>,

        #[arg(long = "unlabel")]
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
    Suspend {
        target: String,
    },

    #[command(about = "Start again what suspension stopped")]
    Resume {
        target: String,
    },

    #[command(
        about = "Give the project a new data key and reseal its secret values under it in the background"
    )]
    RotateKey {
        target: String,
    },

    #[command(
        about = "Remove an empty project. With `--purge`, remove everything in it first: the controller stops and removes its instances and its other records, then the project"
    )]
    Rm {
        target: String,

        #[arg(long)]
        purge: bool,

        #[arg(
            long,
            requires = "purge",
            help = "Wait until the purge has removed the project"
        )]
        wait: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

// The project named on the command line, or the selected one.
pub(crate) async fn current(client: &Client, target: Option<String>) -> Result<String> {
    if let Some(target) = target {
        return Ok(target);
    }

    let whoami: Whoami = client.get(route::WHOAMI).await?;
    whoami
        .project
        .ok_or_else(|| Error::invalid("name a project; every project is selected"))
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
                request_id: request.announce("project", output),
                path,
                kind,
                profile,
                labels: Labels::from_pairs(labels)?,
            };
            create(client, &request, output).await
        }
        Command::Ls { selector, depth } => list(client, selector, depth, output).await,
        Command::Inspect { target } => inspect(client, target, output).await,
        Command::Usage { target } => show_usage(client, target, output).await,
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
            update(client, &target, &request, output).await
        }
        Command::Restrict { limits } => restrict(client, *limits, output).await,
        Command::Suspend { target } => {
            transition(
                client,
                route::project_suspend(route::project_target(&target)),
                output,
            )
            .await
        }
        Command::Resume { target } => {
            transition(
                client,
                route::project_resume(route::project_target(&target)),
                output,
            )
            .await
        }
        Command::RotateKey { target } => rotate_key(client, &target, output).await,
        Command::Rm {
            target,
            purge,
            wait,
            request,
        } => {
            let request = RemoveRequest {
                request_id: request.announce("project removal", output),
                purge,
            };
            remove(client, &target, &request, wait, output).await
        }
    }
}

async fn create(client: &Client, request: &CreateRequest, output: Output) -> Result<ExitCode> {
    let project: Project = client.post(route::PROJECTS, request).await?;
    output.describe(&project)?;
    Ok(ExitCode::SUCCESS)
}

async fn list(
    client: &Client,
    selector: Option<Labels>,
    depth: Option<usize>,
    output: Output,
) -> Result<ExitCode> {
    let path = match selector {
        Some(selector) => format!("{}?selector={selector}", route::PROJECTS),
        None => route::PROJECTS.to_owned(),
    };
    let projects = tree(client.get(&path).await?, depth);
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
            project.kind.as_deref().unwrap_or("-"),
            project.profile.as_deref().unwrap_or("-"),
        ));
    }

    output.table(&projects, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn inspection(client: &Client, target: Option<String>) -> Result<Inspection> {
    let target = current(client, target).await?;
    Ok(client
        .get(&route::project(route::project_target(&target)))
        .await?)
}

async fn inspect(client: &Client, target: Option<String>, output: Output) -> Result<ExitCode> {
    let inspection = inspection(client, target).await?;
    output.describe(&Inspected::from(&inspection))?;
    Ok(ExitCode::SUCCESS)
}

async fn show_usage(client: &Client, target: Option<String>, output: Output) -> Result<ExitCode> {
    let inspection = inspection(client, target).await?;
    output.describe(&usage(&inspection))?;
    Ok(ExitCode::SUCCESS)
}

async fn update(
    client: &Client,
    target: &str,
    request: &UpdateRequest,
    output: Output,
) -> Result<ExitCode> {
    let project: Project = client
        .post(&route::project(route::project_target(target)), request)
        .await?;
    output.describe(&project)?;
    Ok(ExitCode::SUCCESS)
}

async fn restrict(client: &Client, limits: LimitArgs, output: Output) -> Result<ExitCode> {
    let terms: Terms = client.post(route::RESTRICTION, &limits.update()).await?;
    output.describe(&terms.summary())?;
    Ok(ExitCode::SUCCESS)
}

async fn transition(client: &Client, path: String, output: Output) -> Result<ExitCode> {
    let transition: Transition = client.post_empty(&path).await?;
    output.describe(&transition)?;
    Ok(ExitCode::SUCCESS)
}

async fn rotate_key(client: &Client, target: &str, output: Output) -> Result<ExitCode> {
    let key: ProjectKey = client
        .post_empty(&route::project_rotate_key(route::project_target(target)))
        .await?;
    output.describe(&key)?;
    Ok(ExitCode::SUCCESS)
}

async fn remove(
    client: &Client,
    target: &str,
    request: &RemoveRequest,
    wait: bool,
    output: Output,
) -> Result<ExitCode> {
    let project: Project = client
        .post(
            &route::project_remove(route::project_target(target)),
            request,
        )
        .await?;
    if wait {
        purged(client, &project, output).await?;
    }

    output.describe(&project)?;
    Ok(ExitCode::SUCCESS)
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
fn change(set: Option<String>, clear: bool) -> Option<Option<String>> {
    if clear { Some(None) } else { set.map(Some) }
}

// Waits until the controller has removed a project being purged, printing
// what holds it up whenever that changes.
async fn purged(client: &Client, project: &Project, output: Output) -> Result<()> {
    let path = route::project(project.id.to_string());
    let mut shown = None;
    loop {
        let inspection: Inspection = match client.get(&path).await {
            Ok(inspection) => inspection,
            Err(error) if error.is_not_found() => return Ok(()),
            Err(error) => return Err(error.into()),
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

        time::sleep(PURGE_INTERVAL).await;
    }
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
