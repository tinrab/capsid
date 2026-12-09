use std::{collections::BTreeSet, io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Validate,
    admission::{DEFAULT_TIMEOUT_MS, Failure, Hook, HookSpec, Mode, Operation, PutHook, Target},
    api::route,
    time::UnixMillis,
};
use clap::Subcommand;

use crate::{
    output,
    project::{self, ProjectNames},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    // Creates or changes an admission hook: a script or an HTTPS endpoint
    // that sees each deploy, create, or run in this project and the projects
    // below it, and may refuse it or, with --mode mutate, change its spec.
    Set {
        name: String,

        // A script of this project, served by one of its script hosts.
        #[arg(long, conflicts_with = "url", required_unless_present = "url")]
        script: Option<String>,

        // An HTTPS endpoint that receives a POST for each request.
        #[arg(long)]
        url: Option<String>,

        // The requests the hook sees, separated by commas: deploy, create,
        // and run.
        #[arg(
            long = "on",
            value_delimiter = ',',
            default_value = "deploy,create,run"
        )]
        operations: Vec<Operation>,

        #[arg(long, default_value_t = Mode::Validate)]
        mode: Mode,

        #[arg(long, default_value_t = DEFAULT_TIMEOUT_MS)]
        timeout_ms: u32,

        // What a request meets when the hook cannot answer: deny refuses it,
        // and allow lets it through and records the failure.
        #[arg(long, default_value_t = Failure::Deny)]
        failure: Failure,
    },

    Ls,

    Rm {
        name: String,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Set {
            name,
            script,
            url,
            operations,
            mode,
            timeout_ms,
            failure,
        } => {
            let target = match (script, url) {
                (Some(script), None) => Target::Script { script },
                (None, Some(url)) => Target::Url { url },
                _ => return Err(Error::invalid("a hook calls either --script or --url")),
            };
            let spec = HookSpec {
                target,
                operations: operations.into_iter().collect::<BTreeSet<_>>(),
                mode,
                timeout_ms,
                failure,
            };
            spec.validate()?;
            let hook: Hook = client
                .post(&route::hook(route::name(&name)?), &PutHook { spec })
                .await?;
            output::describe(json, &hook)?;
        }
        Command::Ls => {
            let hooks: Vec<Hook> = client.get(route::HOOKS).await?;
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            let now = UnixMillis::now();
            output::show(json, &hooks, |out| {
                writeln!(
                    out,
                    "{}NAME\tTARGET\tON\tMODE\tTIMEOUT MS\tFAILURE\tLAST FAILURE",
                    ProjectNames::header(projects)
                )?;
                for hook in &hooks {
                    let target = match &hook.spec.target {
                        Target::Script { script } => format!("script/{script}"),
                        Target::Url { url } => url.clone(),
                    };
                    let on: Vec<&str> = hook.spec.operations.iter().map(|o| o.as_str()).collect();
                    let last = hook.last_failure.as_ref().map_or_else(
                        || "-".to_owned(),
                        |failure| {
                            let ago = now.as_ms().saturating_sub(failure.at.as_ms()) / 1000;
                            format!("{ago}s ago: {}", failure.reason)
                        },
                    );
                    writeln!(
                        out,
                        "{}{}\t{target}\t{}\t{}\t{}\t{}\t{last}",
                        ProjectNames::cell(projects, hook.project),
                        hook.name,
                        on.join(","),
                        hook.spec.mode,
                        hook.spec.timeout_ms,
                        hook.spec.failure,
                    )?;
                }
                Ok(())
            })?;
        }
        Command::Rm { name } => {
            let hook: Hook = client
                .post(
                    &route::hook_remove(route::name(&name)?),
                    &serde_json::json!({}),
                )
                .await?;
            output::describe(json, &hook)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
