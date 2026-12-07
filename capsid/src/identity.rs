use std::{
    io::{self, IsTerminal, Read},
    process::ExitCode,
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

use crate::output;

const MAX_TOKEN_BYTES: u64 = 16 * 1024;

#[derive(Subcommand)]
pub(crate) enum Command {
    Inspect,

    Set(Set),

    // Publishes a new key of each kind, which signs once verifiers have had
    // the publish delay to fetch it.
    Rotate {
        #[arg(long)]
        kind: Option<KeyKind>,

        // Signs with the new key at once, for a key that leaked.
        #[arg(long)]
        now: bool,
    },

    // Prints the key set, for publishing at the issuer URL.
    Jwks,

    // Prints the OpenID discovery document, for publishing at the issuer URL.
    Discovery,

    // Checks a token, given or read from stdin, against the published keys,
    // and prints its claims.
    Verify {
        #[arg(long)]
        audience: Option<String>,

        token: Option<String>,
    },
}

#[derive(Args)]
pub(crate) struct Set {
    // An HTTPS URL that serves the discovery document; empty removes it.
    #[arg(long)]
    issuer: Option<String>,

    #[arg(long)]
    trust_domain: Option<String>,

    #[arg(long)]
    default_lifetime_seconds: Option<u32>,

    #[arg(long)]
    max_lifetime_seconds: Option<u32>,
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Inspect => {
            let status: Status = client.get(route::IDENTITY).await?;
            output::describe(json, &status)?;
        }
        Command::Set(set) => {
            let update = SettingsUpdate {
                trust_domain: set.trust_domain,
                issuer: set.issuer,
                default_lifetime_seconds: set.default_lifetime_seconds,
                max_lifetime_seconds: set.max_lifetime_seconds,
            };
            let settings: Settings = client.post(route::IDENTITY_SETTINGS, &update).await?;
            output::describe(json, &settings)?;
        }
        Command::Rotate { kind, now } => {
            let status: Status = client
                .post(route::IDENTITY_ROTATE, &RotateRequest { kind, now })
                .await?;
            output::describe(json, &status)?;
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
            output::describe(json, &claims)?;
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
