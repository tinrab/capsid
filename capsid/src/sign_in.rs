use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_client::{Client, Credentials};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_host::atomic_json;
use capsid_model::{
    api::route,
    oidc::{CURRENT_SESSION, Revoked, Session, SignInLine, SignInRequest},
};
use clap::{Args, Subcommand};

use crate::{
    context,
    output::{self, Output, Table},
};

#[derive(Args)]
pub(crate) struct LoginArgs {
    #[arg(
        help = "A sign-in file from `capsid oidc sign-in-file`; the context it makes is named by --context, or after the provider. Without one, signs in again through the selected context"
    )]
    file: Option<PathBuf>,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Your own sessions, or everyone's in the selected project where you hold session.read"
    )]
    Ls,

    #[command(about = "Ends a session, which stops its bearer at once")]
    Revoke { id: String },
}

// Signs a person in through the provider a sign-in file or context names,
// and keeps the session as the active context.
pub(crate) async fn login(
    args: LoginArgs,
    context: Option<&str>,
    output: Output,
) -> Result<ExitCode> {
    let (name, mut credentials) = if let Some(file) = args.file {
        let credentials = Credentials::read(&file)?;
        let Some(sign_in) = &credentials.sign_in else {
            return Err(Error::invalid(format!(
                "{} names no provider to sign in through",
                file.display()
            )));
        };
        let name = context.map_or_else(|| sign_in.provider.clone(), str::to_owned);
        (name, credentials)
    } else {
        let (name, _, credentials) = context::sign_in_credentials(context)?;
        (name, credentials)
    };
    let sign_in = credentials
        .sign_in
        .clone()
        .ok_or_else(|| Error::invalid("the credentials name no provider to sign in through"))?;
    credentials.token.clear();
    credentials.expires_at = None;
    let client = Client::https(&credentials)?;
    let request = SignInRequest {
        provider: sign_in.provider,
        project: sign_in.project,
    };
    let finished = client.sign_in(&request, |line| show(line, output)).await?;
    let (session, bearer) = match finished {
        SignInLine::Session { session, bearer } => (session, bearer),
        SignInLine::Failed { failure, reason } => return Err(Error::failure(failure, reason)),
        SignInLine::Code { .. } => {
            return Err(Error::internal("the sign-in ended on a second code"));
        }
    };
    credentials.token = bearer;
    credentials.expires_at = Some(session.expires_at);
    context::keep_sign_in(&name, &credentials)?;
    if output.json {
        output.describe(&session)?;
    } else {
        eprintln!(
            "signed in as {} of {} until {}; context {name} is active",
            session.person,
            session.provider_name,
            session.expires_at.timestamp()
        );
    }
    Ok(ExitCode::SUCCESS)
}

// The code to approve, on stderr so the person sees it under --json too.
fn show(line: &SignInLine, output: Output) {
    let SignInLine::Code {
        user_code,
        verification_uri,
        verification_uri_complete,
        ..
    } = line
    else {
        return;
    };
    if output.json {
        if let Ok(text) = serde_json::to_string(line) {
            let _ = writeln!(output::stdout(), "{text}");
        }
        return;
    }

    if let Some(complete) = verification_uri_complete {
        eprintln!("To sign in, open {complete}\nand check that it shows the code {user_code}");
    } else {
        eprintln!("To sign in, open {verification_uri}\nand enter the code {user_code}");
    }
}

// Revokes the context's session, unless it has ended already, and forgets
// its bearer; the context stays, for the next `capsid login`.
pub(crate) async fn logout(context: Option<&str>, output: Output) -> Result<ExitCode> {
    let (name, path, mut credentials) = context::sign_in_credentials(context)?;
    if !credentials.token.is_empty() {
        let client = Client::https(&credentials)?;
        let revoked = client
            .post_empty::<Revoked>(&route::session_revoke(CURRENT_SESSION))
            .await;
        match revoked {
            Ok(revoked) => output.describe(&revoked.session)?,
            Err(error) if error.category() == Category::Unauthenticated => {}
            Err(error) => return Err(error.into()),
        }

        credentials.token.clear();
        credentials.expires_at = None;
        atomic_json(&path, &credentials)?;
    }

    output.progress(format_args!("signed out of context {name}"));
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Ls => {
            let sessions: Vec<Session> = client.get(route::SESSIONS).await?;
            let mut table = Table::new("ID\tPERSON\tPROVIDER\tEXPIRES\tREVOKED");
            for session in &sessions {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    session.id,
                    session.person,
                    session.provider_name,
                    session.expires_at.timestamp(),
                    session.revoked_at.is_some()
                ));
            }

            output.table(&sessions, table)?;
        }
        Command::Revoke { id } => {
            let revoked: Revoked = client.post_empty(&route::session_revoke(&id)).await?;
            output.describe(&revoked.session)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
