use std::{collections::BTreeMap, io::Write, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Category, ProjectId,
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

use crate::{cli::RequestArgs, daemon, output, profile::LimitArgs};

// How often `project rm --purge --wait` checks the project; the controller
// advances a purge once a second.
const PURGE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    // Creates a project, or with a path such as `x/acme` one below another:
    // paths start at the caller's own project.
    Create {
        path: String,

        // What the project stands for in the platform that makes it, such as
        // `customer` or `team`; Capsid only stores it.
        #[arg(long)]
        kind: Option<String>,

        // A profile of the parent whose quota, policy, and ceilings apply. A
        // top-level project gets `default` without one; a project below
        // another lives within its parent's terms.
        #[arg(long)]
        profile: Option<String>,

        // A label the provider keeps on the project, such as `customer=acme`.
        #[arg(long = "label", value_parser = daemon::label)]
        labels: Vec<(String, String)>,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Lists the projects the caller sees as a tree, from its own project
    // down.
    Ls {
        // Lists only projects with these labels, as `KEY=VALUE[,KEY=VALUE]`.
        #[arg(long)]
        selector: Option<Labels>,

        // Levels to show below the top of the listing; 1 shows only the top.
        #[arg(long)]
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

        // Drops the project's own profile, so only its parent's terms apply.
        #[arg(long)]
        no_profile: bool,

        #[arg(long, conflicts_with = "no_kind")]
        kind: Option<String>,

        #[arg(long)]
        no_kind: bool,

        #[arg(long = "label", value_parser = daemon::label)]
        labels: Vec<(String, String)>,

        #[arg(long = "unlabel")]
        unlabels: Vec<String>,
    },

    // Lowers what the selected project's profile allows: quota limits,
    // budgets, rates, and ceilings. A value above the profile's changes
    // nothing.
    Restrict {
        #[command(flatten)]
        limits: Box<LimitArgs>,
    },

    // Refuses new instances, runs, deploys, and claims in the project and
    // stops what runs; reads still work.
    Suspend {
        target: String,
    },

    // Starts again what suspension stopped.
    Resume {
        target: String,
    },

    // Gives the project a new data key and reseals its secret values under
    // it in the background.
    RotateKey {
        target: String,
    },

    // Removes an empty project. With `--purge`, removes everything in it
    // first: the controller stops and removes its instances and its other
    // records, then the project.
    Rm {
        target: String,

        #[arg(long)]
        purge: bool,

        // Waits until the purge has removed the project.
        #[arg(long, requires = "purge")]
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

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            path,
            kind,
            profile,
            labels,
            request,
        } => {
            let request = CreateRequest {
                request_id: request.announce("project", json),
                path,
                kind,
                profile,
                labels: Labels::try_from(labels.into_iter().collect::<BTreeMap<_, _>>())?,
            };
            let project: Project = client.post(route::PROJECTS, &request).await?;
            output::describe(json, &project)?;
        }
        Command::Ls { selector, depth } => {
            let path = match selector {
                Some(selector) => format!("{}?selector={selector}", route::PROJECTS),
                None => route::PROJECTS.to_owned(),
            };
            let projects = tree(client.get(&path).await?, depth);
            output::show(json, &projects, |out| {
                writeln!(out, "PROJECT\tKIND\tPROFILE\tSTATE")?;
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
                    writeln!(
                        out,
                        "{indent}{}\t{}\t{}\t{state}",
                        project.name,
                        project.kind.as_deref().unwrap_or("-"),
                        project.profile.as_deref().unwrap_or("-"),
                    )?;
                }
                Ok(())
            })?;
        }
        Command::Inspect { target } => {
            let target = current(client, target).await?;
            let inspection: Inspection = client
                .get(&route::project(route::project_target(&target)))
                .await?;
            output::describe(json, &Inspected::from(&inspection))?;
        }
        Command::Usage { target } => {
            let target = current(client, target).await?;
            let inspection: Inspection = client
                .get(&route::project(route::project_target(&target)))
                .await?;
            output::describe(json, &usage(&inspection))?;
        }
        Command::Set {
            target,
            profile,
            no_profile,
            kind,
            no_kind,
            labels,
            unlabels,
        } => {
            let labels = labels
                .into_iter()
                .map(|(key, value)| (key, Some(value)))
                .chain(unlabels.into_iter().map(|key| (key, None)))
                .collect();
            let request = UpdateRequest {
                profile: change(profile, no_profile),
                kind: change(kind, no_kind),
                labels,
            };
            let project: Project = client
                .post(&route::project(route::project_target(&target)), &request)
                .await?;
            output::describe(json, &project)?;
        }
        Command::Restrict { limits } => {
            let terms: Terms = client.post(route::RESTRICTION, &limits.update()).await?;
            output::describe(json, &terms.summary())?;
        }
        Command::Suspend { target } => {
            let transition: Transition = client
                .post(
                    &route::project_suspend(route::project_target(&target)),
                    &serde_json::json!({}),
                )
                .await?;
            output::describe(json, &transition)?;
        }
        Command::RotateKey { target } => {
            let key: ProjectKey = client
                .post(
                    &route::project_rotate_key(route::project_target(&target)),
                    &serde_json::json!({}),
                )
                .await?;
            output::show(json, &key, |out| {
                writeln!(out, "{target} key generation {}", key.generation)
            })?;
        }
        Command::Resume { target } => {
            let transition: Transition = client
                .post(
                    &route::project_resume(route::project_target(&target)),
                    &serde_json::json!({}),
                )
                .await?;
            output::describe(json, &transition)?;
        }
        Command::Rm {
            target,
            purge,
            wait,
            request,
        } => {
            let request = RemoveRequest {
                request_id: request.announce("project removal", json),
                purge,
            };
            let project: Project = client
                .post(
                    &route::project_remove(route::project_target(&target)),
                    &request,
                )
                .await?;
            if wait {
                purged(client, &project, json).await?;
            }

            output::describe(json, &project)?;
        }
    }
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
fn change(set: Option<String>, clear: bool) -> Option<Option<String>> {
    if clear { Some(None) } else { set.map(Some) }
}

// Waits until the controller has removed a project being purged, printing
// what holds it up whenever that changes.
async fn purged(client: &Client, project: &Project, json: bool) -> Result<()> {
    let path = route::project(project.id.to_string());
    let mut shown = None;
    loop {
        let inspection: Inspection = match client.get(&path).await {
            Ok(inspection) => inspection,
            Err(error) if error.category() == Category::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let blocked = inspection
            .project
            .removal
            .and_then(|removal| removal.blocked);
        if blocked != shown {
            if let Some(reason) = &blocked
                && !json
            {
                eprintln!("waiting: {reason}");
            }

            shown = blocked;
        }

        tokio::time::sleep(PURGE_INTERVAL).await;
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
        .into_iter()
        .map(|limit| Used {
            limit: limit.as_str(),
            used: inspection.usage.get(limit),
            quota: inspection.terms.limit(limit),
            unit: limit.unit(),
        })
        .collect()
}

// Project names for the PROJECT column that listings across every project
// add; None when the listing covers one project.
pub(crate) async fn column(client: &Client) -> Result<Option<ProjectNames>> {
    if !client.lists_all_projects() {
        return Ok(None);
    }

    let projects: Vec<Project> = client.get(route::PROJECTS).await?;
    Ok(Some(ProjectNames(
        projects
            .into_iter()
            .map(|project| (project.id, project.path))
            .collect(),
    )))
}

pub(crate) struct ProjectNames(BTreeMap<ProjectId, String>);

impl ProjectNames {
    pub(crate) fn header(names: Option<&Self>) -> &'static str {
        if names.is_some() { "PROJECT\t" } else { "" }
    }

    pub(crate) fn cell(names: Option<&Self>, project: ProjectId) -> String {
        names.map_or_else(String::new, |names| {
            let name = names
                .0
                .get(&project)
                .cloned()
                .unwrap_or_else(|| project.to_string());
            format!("{name}\t")
        })
    }
}
