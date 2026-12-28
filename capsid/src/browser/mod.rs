mod build;
pub(crate) mod driver;
pub(crate) mod start;

use std::{
    io::{self, Read as _},
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU16,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::Selector;
use clap::{Args, Subcommand};
use serde_json::json;
use tokio::{fs, net::TcpListener};

use crate::{
    cli::parse,
    instance::{command::DEFAULT_TIMEOUT, forward, screen},
    output::{self, Output},
};

pub(crate) use crate::browser::driver::Answer;

// Where Chromium listens for the DevTools protocol, in the sandbox and by
// default here too.
const DEVTOOLS_PORT: NonZeroU16 = NonZeroU16::MIN.saturating_add(9221);

pub(crate) const ASK_TIMEOUT: Duration = Duration::from_mins(5);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Build the browser's image in the project; build it again for a newer Chromium"
    )]
    Build(build::BuildArgs),

    #[command(about = "Start a sandbox with a browser, and wait until it takes commands")]
    Start(Box<start::StartArgs>),

    #[command(
        about = "Forward a local port to the browser's DevTools until Ctrl-C, for Playwright, Puppeteer, or browser-use"
    )]
    Connect {
        #[arg(help = "The browser; it wakes if it sleeps")]
        target: Selector,

        #[arg(default_value_t = DEVTOOLS_PORT.get(), help = "The local port, or 0 for a free one")]
        port: u16,
    },

    #[command(
        about = "Run Playwright code in the browser, from standard input or --code, and print its result as JSON"
    )]
    Run(RunArgs),

    #[command(
        about = "Type one of the browser's secrets into a field, if the field is on the secret's host"
    )]
    Fill {
        #[arg(help = "The browser; it wakes if it sleeps")]
        target: Selector,

        #[arg(help = "A Playwright selector of the field, such as 'input[type=password]'")]
        selector: String,

        #[arg(help = "The name that --secret gave the secret")]
        secret: String,
    },

    #[command(
        about = "Ask whoever has the browser's screen to do something, and wait until they click Done; fails if nobody does"
    )]
    Ask {
        #[arg(help = "The browser; it wakes if it sleeps")]
        target: Selector,

        #[arg(help = "What they should do, in up to 500 characters")]
        message: String,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long to wait, up to 10m; 5m by default"
        )]
        timeout: Option<Duration>,
    },
}

#[derive(Args)]
pub(crate) struct RunArgs {
    #[arg(help = "The browser; it wakes if it sleeps")]
    target: Selector,

    #[arg(
        long,
        help = "JavaScript that gets `page`, `context`, `browser`, `state`, and `console`, and may `await` and `return`"
    )]
    code: Option<String>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long the code may take, such as 5m; 1m by default"
    )]
    timeout: Option<Duration>,

    #[arg(
        long,
        value_name = "FILE",
        help = "Write what the screen shows afterwards to a PNG file"
    )]
    screenshot: Option<PathBuf>,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Build(args) => build::run(args, client, output).await,
        Command::Start(args) => {
            let browser = start::start(client, *args, output).await?;
            output.progress(format_args!(
                "watch it with `capsid screen {}`",
                browser.spec.name
            ));
            output.line(&browser, &browser.spec.name)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Connect { target, port } => {
            connect(client, &target, port, output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Run(args) => evaluate(client, args).await,
        Command::Fill {
            target,
            selector,
            secret,
        } => {
            let browser = forward::wake(client, &target).await?;
            let answer = driver::fill(client, &browser, &secret, &selector).await?;
            output.line(
                &answer,
                format_args!("typed {secret} into {selector} on {}", answer.url),
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Ask {
            target,
            message,
            timeout,
        } => {
            let timeout = timeout.unwrap_or(ASK_TIMEOUT);
            let browser = forward::wake(client, &target).await?;
            let done = driver::ask(client, &browser, message, timeout).await?;
            output.line(
                &json!({ "done": done }),
                if done { "done" } else { "nobody clicked Done" },
            )?;
            Ok(if done {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
    }
}

async fn connect(client: &Client, target: &Selector, port: u16, output: Output) -> Result<()> {
    let browser = forward::wake(client, target).await?;
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).await?;
    let url = format!("http://{}", listener.local_addr()?);
    output.line(&json!({ "url": url }), &url)?;
    let destination = format!("the browser {}", browser.spec.name);
    forward::relay(listener, &destination, async || {
        Ok(client.attach_tcp(browser.id, DEVTOOLS_PORT).await?)
    })
    .await
}

// Prints the answer also when the code failed, since its log says how far it
// got.
async fn evaluate(client: &Client, args: RunArgs) -> Result<ExitCode> {
    let code = if let Some(code) = args.code {
        code
    } else {
        let mut code = String::new();
        io::stdin().lock().read_to_string(&mut code)?;
        code
    };

    let timeout = args.timeout.unwrap_or(DEFAULT_TIMEOUT);
    let browser = forward::wake(client, &args.target).await?;
    let answer = driver::run(client, &browser, code, timeout).await?;
    if let Some(path) = args.screenshot {
        let picture = screen::open(client, browser.id).await?.picture().await?;
        fs::write(&path, picture.png()?).await?;
    }

    output::print_json(&answer)?;
    Ok(if answer.error.is_some() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}
