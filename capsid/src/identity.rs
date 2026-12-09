use std::{
    io::{self, IsTerminal, Read},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_identity::workload::{Expected, verify_token};
use capsid_model::{
    api::route,
    identity::{Discovery, Jwks, KeyKind, RotateRequest, Settings, SettingsUpdate, Status},
    time::UnixMillis,
};
use clap::{Args, Subcommand};

use crate::{
    cli::parse,
    conversion::to_u32,
    output::{self, Output},
};

const MAX_TOKEN_BYTES: u64 = 16 * 1024;

#[derive(Subcommand)]
pub(crate) enum Command {
    Inspect,

    Set(Set),

    #[command(
        about = "Publishes a new key of each kind, which signs once verifiers have had the publish delay to fetch it"
    )]
    Rotate {
        #[arg(long)]
        kind: Option<KeyKind>,

        #[arg(long, help = "Signs with the new key at once, for a key that leaked")]
        now: bool,
    },

    #[command(about = "Prints the key set, for publishing at the issuer URL")]
    Jwks,

    #[command(about = "Prints the OpenID discovery document, for publishing at the issuer URL")]
    Discovery,

    #[command(
        about = "Checks a token, given or read from stdin, against the published keys, and prints its claims"
    )]
    Verify {
        #[arg(long)]
        audience: Option<String>,

        token: Option<String>,
    },
}

#[derive(Args)]
pub(crate) struct Set {
    #[arg(
        long,
        help = "An HTTPS URL that serves the discovery document; empty removes it"
    )]
    issuer: Option<String>,

    #[arg(long)]
    trust_domain: Option<String>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "The lifetime of a token or certificate that asks for none, in whole seconds, such as 15m"
    )]
    default_lifetime: Option<Duration>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "The longest lifetime a token or certificate may ask for, in whole seconds, such as 24h"
    )]
    max_lifetime: Option<Duration>,
}

// A lifetime flag as the whole seconds the settings record.
fn lifetime_seconds(lifetime: Option<Duration>, flag: &str) -> Result<Option<u32>> {
    lifetime
        .map(|lifetime| {
            to_u32(
                parse::seconds(lifetime, flag, 1..=u64::from(u32::MAX))?,
                flag,
            )
        })
        .transpose()
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Inspect => {
            let status: Status = client.get(route::IDENTITY).await?;
            output.describe(&status)?;
        }
        Command::Set(set) => {
            let update = SettingsUpdate {
                trust_domain: set.trust_domain,
                issuer: set.issuer,
                default_lifetime_seconds: lifetime_seconds(
                    set.default_lifetime,
                    "--default-lifetime",
                )?,
                max_lifetime_seconds: lifetime_seconds(set.max_lifetime, "--max-lifetime")?,
            };
            let settings: Settings = client.post(route::IDENTITY_SETTINGS, &update).await?;
            output.describe(&settings)?;
        }
        Command::Rotate { kind, now } => {
            let status: Status = client
                .post(route::IDENTITY_ROTATE, &RotateRequest { kind, now })
                .await?;
            output.describe(&status)?;
        }
        Command::Jwks => {
            let keys: Jwks = client.get(route::IDENTITY_JWKS).await?;
            output::print_json(&keys)?;
        }
        Command::Discovery => {
            let discovery: Discovery = client.get(route::IDENTITY_DISCOVERY).await?;
            output::print_json(&discovery)?;
        }
        Command::Verify { audience, token } => {
            let token = match token {
                Some(token) => token,
                None => read_token()?,
            };
            let keys: Jwks = client.get(route::IDENTITY_JWKS).await?;
            let status: Status = client.get(route::IDENTITY).await?;
            let issuer = status.settings.token_issuer();
            let expected = Expected {
                issuer: Some(&issuer),
                audience: audience.as_deref(),
            };
            let claims = verify_token(&token, &keys, &expected, UnixMillis::now())?;
            output.describe(&claims)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn read_token() -> Result<String> {
    if io::stdin().is_terminal() {
        return Err(Error::invalid(
            "pass the token as an argument or pipe it to stdin",
        ));
    }

    let mut token = String::new();
    io::stdin()
        .take(MAX_TOKEN_BYTES)
        .read_to_string(&mut token)?;
    Ok(token.trim().to_owned())
}
