use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    Instance, Selector, Validate as _,
    api::route,
    change::{Change, ChangeRequest, Delay},
    egress::AllowedHost,
};
use clap::Args;

use crate::{
    cli::{RequestArgs, parse},
    egress::EgressArgs,
    output::Output,
};

#[derive(Args)]
#[command(
    mut_arg("egress", |arg| arg.help(
        "Where it may connect from now on: `closed`, which also ends its connections, or `public`. A sandbox that started with `none` has no network card, so this can't change it"
    )),
    mut_arg("allowed_hosts", |arg| arg.help(
        "A host that it may reach as well, at port 443 unless you name one; repeat for several"
    )),
    mut_arg("secret_hosts", |arg| arg.help(
        "A host at which Capsid adds the secret to each request from now on, written as for `capsid run`; repeat for several"
    ))
)]
pub(crate) struct SetArgs {
    #[arg(help = "The sandbox, which may run, sleep, or be stopped")]
    target: Selector,

    #[arg(
        long,
        value_name = "TIME",
        value_parser = parse::delay,
        help = "Stop it this long from now, such as 2h, or `never`; a later start gives it the same time again"
    )]
    lifetime: Option<Delay>,

    #[arg(
        long,
        value_name = "TIME",
        value_parser = parse::delay,
        help = "Let it sleep after this long without use, or `never`"
    )]
    sleep_after: Option<Delay>,

    #[arg(
        long = "tag",
        value_name = "KEY=VALUE|KEY-",
        value_parser = parse::mark,
        help = "A tag to set, or as `KEY-` one to remove; repeat for several"
    )]
    tags: Vec<(String, Option<String>)>,

    #[command(flatten)]
    egress: EgressArgs,

    #[arg(
        long = "deny-host",
        value_name = "HOST[:PORT]",
        conflicts_with_all = ["egress", "egress_policy"],
        help = "A host that it may no longer reach, with the secrets there; repeat for several"
    )]
    denied_hosts: Vec<AllowedHost>,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(args: SetArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let change = Change {
        lifetime: args.lifetime,
        sleep_after: args.sleep_after,
        tags: args.tags.into_iter().collect(),
        egress: args.egress.change(args.denied_hosts)?,
    };
    change.validate()?;
    let request = ChangeRequest {
        request_id: args.request.announce("change", output),
        change,
    };
    let instance: Instance = client
        .post(&route::instance_set(&args.target), &request)
        .await?;
    output.line(&instance, &instance.spec.name)?;
    Ok(ExitCode::SUCCESS)
}
