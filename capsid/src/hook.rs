use std::{collections::BTreeSet, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, Validate,
    admission::{
        DEFAULT_TIMEOUT_MS, Failure, Hook, HookSpec, Mode, Operation, PutHookRequest, Target,
    },
    api::route,
    time::UnixMillis,
};
use clap::Subcommand;

use crate::{
    cli::parse,
    conversion::to_u32,
    output::{Output, Table, joined, or_dash, span},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create or change an admission hook: a script or an HTTPS endpoint that sees each deploy, create, or run, and each function and pool deployed, in this project and the projects below it, and may refuse it or, with --mode mutate, change its spec"
    )]
    Put {
        name: Name,

        #[arg(
            long,
            conflicts_with = "url",
            required_unless_present = "url",
            help = "A script of this project, served by one of its script hosts"
        )]
        script: Option<Name>,

        #[arg(long, help = "An HTTPS endpoint that receives a POST for each request")]
        url: Option<String>,

        #[arg(
            long = "on",
            value_delimiter = ',',
            default_value = "deploy,create,run,function,pool,object",
            help = "The requests the hook sees, separated by commas: deploy, create, run, the deploys of a function or a pool, and the objects of kinds"
        )]
        operations: Vec<Operation>,

        #[arg(long, default_value_t = Mode::Validate, help = "Whether the hook only refuses requests, or may also change them")]
        mode: Mode,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long the hook may take to answer, such as 500ms; 2s by default"
        )]
        timeout: Option<Duration>,

        #[arg(long, default_value_t = Failure::Deny, help = "What a request meets when the hook cannot answer: deny refuses it, and allow lets it through and records the failure")]
        failure: Failure,
    },

    #[command(about = "List the hooks")]
    Ls,

    #[command(about = "Remove a hook")]
    Rm { name: Name },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Put {
            name,
            script,
            url,
            operations,
            mode,
            timeout,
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
                timeout_ms: timeout.map_or(Ok(DEFAULT_TIMEOUT_MS), |timeout| {
                    to_u32(millis(timeout), "--timeout")
                })?,
                failure,
            };
            spec.validate()?;
            let hook: Hook = client
                .post(&route::hook(&name), &PutHookRequest { spec })
                .await?;
            output.line(&hook, &hook.name)?;
        }
        Command::Ls => {
            let hooks: Vec<Hook> = client.get(route::HOOKS).await?;
            let now = UnixMillis::now();
            let mut table = Table::listing(
                client,
                "NAME\tTARGET\tON\tMODE\tTIMEOUT\tFAILURE\tLAST FAILURE",
            )
            .await?;
            for hook in &hooks {
                let target = match &hook.spec.target {
                    Target::Script { script } => format!("script/{script}"),
                    Target::Url { url } => url.clone(),
                };
                let on = hook
                    .spec
                    .operations
                    .iter()
                    .map(|operation| operation.as_str());
                let last = or_dash(hook.last_failure.as_ref().map(|failure| {
                    let ago = now.duration_since(failure.at).as_secs();
                    format!("{ago}s ago: {}", failure.reason)
                }));
                table.project_row(
                    hook.project,
                    format_args!(
                        "{}\t{target}\t{}\t{}\t{}\t{}\t{last}",
                        hook.name,
                        joined(on),
                        hook.spec.mode,
                        span(hook.spec.timeout_ms.into()),
                        hook.spec.failure,
                    ),
                );
            }

            output.table(&hooks, table)?;
        }
        Command::Rm { name } => {
            let hook: Hook = client.post_empty(&route::hook_remove(&name)).await?;
            output.line(&hook, &hook.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
