use std::{
    env, fs,
    io::{self, Write},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command as Process, ExitCode},
};

use capsid_client::{Client, Credentials, SignIn};
use capsid_core::{Category, ErrorReport, IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::atomic_json;
use capsid_model::{
    api::{SshHostKey, route},
    ca::Signed,
    oidc::{CURRENT_SESSION, Session, SignInLine, SignInRequest, SshCertificateRequest},
};
use clap::{Args, Subcommand};
use url::Url;

use crate::{
    browser, context,
    output::{self, Output, Table, or_dash},
};

#[derive(Args)]
pub(crate) struct LoginArgs {
    #[arg(
        conflicts_with = "url",
        help = "A sign-in file from `capsid oidc sign-in-file`; the context it makes is named by --context, or after the provider. Without one, signs in again through the selected context"
    )]
    file: Option<PathBuf>,

    #[arg(
        long,
        help = "The URL of the cluster's route to the API, such as https://capsid.example, in place of a sign-in file; the person signs in in a browser"
    )]
    url: Option<String>,

    #[arg(
        long,
        requires = "url",
        help = "A provider to sign in through with a device code, in place of a browser"
    )]
    provider: Option<String>,

    #[arg(
        long = "provider-project",
        requires = "url",
        help = "The project whose provider it is, when it isn't the cluster's; in a browser, the project whose providers are offered besides the cluster's"
    )]
    provider_project: Option<String>,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "List your own sessions, or everyone's in the selected project where you hold session.read"
    )]
    Ls,

    #[command(about = "End a session, which stops its bearer at once")]
    Revoke { id: String },
}

// Signs a person in through the provider a sign-in file or context names,
// and keeps the session as the active context.
pub(crate) async fn login(
    args: LoginArgs,
    context: Option<&str>,
    output: Output,
) -> Result<ExitCode> {
    let (name, mut credentials, sign_in) = if let Some(file) = args.file {
        let credentials = Credentials::read_sign_in(&file)?;
        let Some(sign_in) = credentials.sign_in.clone() else {
            unreachable!("a sign-in file names its provider");
        };
        let name = context_name(context, &credentials, &sign_in);
        (name, credentials, sign_in)
    } else if let Some(url) = args.url {
        let sign_in = SignIn {
            provider: args.provider,
            project: args.provider_project,
        };
        let mut credentials = Credentials::at(url, None, None);
        credentials.sign_in = Some(sign_in.clone());
        credentials.validate()?;
        let name = context_name(context, &credentials, &sign_in);
        (name, credentials, sign_in)
    } else {
        let (name, _, credentials, sign_in) = context::sign_in_credentials(context)?;
        (name, credentials, sign_in)
    };
    context::check_sign_in(&name)?;
    credentials.token = None;
    let (session, bearer) = match sign_in.provider {
        Some(provider) => {
            let request = SignInRequest {
                provider,
                project: sign_in.project,
            };
            let client = Client::https(&credentials)?;
            client.sign_in(&request, |line| show(line, output)).await?
        }
        None => browser::sign_in(&credentials).await?,
    };
    credentials.token = Some(bearer);
    context::keep(&name, &credentials)?;
    let key = context::ssh_key(&name)?;
    if key.try_exists()? {
        // The session is kept already; a certificate that failed to renew
        // only needs `capsid ssh setup` again.
        match certify(&Client::https(&credentials)?, &key).await {
            Ok(_) => output.progress(format_args!(
                "renewed the SSH certificate of {}",
                key.display()
            )),
            Err(error) => eprintln!(
                "warning: the SSH certificate of {} was not renewed: {}",
                key.display(),
                error.report()
            ),
        }
    }

    if output.json {
        output::json(&mut output::stdout(), &session, false)?;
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

// The context a sign-in makes, unless --context names it: the provider's
// name, or the host of the API's URL.
fn context_name(context: Option<&str>, credentials: &Credentials, sign_in: &SignIn) -> String {
    if let Some(context) = context {
        return context.to_owned();
    }

    let host = credentials
        .url
        .as_deref()
        .and_then(|url| Url::parse(url).ok())
        .and_then(|url| {
            let host = url.host_str()?;
            Some(host.replace(|character: char| !character.is_ascii_alphanumeric(), "-"))
        });
    sign_in
        .provider
        .clone()
        .or(host)
        .unwrap_or_else(|| "capsid".to_owned())
}

// The code to approve: for a reader on stderr, and under --json as the first
// line on stdout, which the session follows.
fn show(line: &SignInLine, output: Output) -> io::Result<()> {
    let SignInLine::Code {
        user_code,
        verification_uri,
        verification_uri_complete,
        ..
    } = line
    else {
        return Ok(());
    };
    if output.json {
        return output::json(&mut output::stdout(), line, false);
    }

    if let Some(complete) = verification_uri_complete {
        eprintln!("To sign in, open {complete}\nand check that it shows the code {user_code}");
    } else {
        eprintln!("To sign in, open {verification_uri}\nand enter the code {user_code}");
    }
    Ok(())
}

// Revokes the context's session, unless it has ended already, and forgets
// its bearer; the context stays, for the next `capsid login`.
pub(crate) async fn logout(context: Option<&str>, output: Output) -> Result<ExitCode> {
    let (name, path, mut credentials, _) = context::sign_in_credentials(context)?;
    if credentials.token.is_some() {
        let client = Client::https(&credentials)?;
        let revoked = client
            .post_empty::<Session>(&route::session_revoke(CURRENT_SESSION))
            .await;
        match revoked {
            Ok(session) => output.describe(&session)?,
            Err(error) if error.category() == Category::Unauthenticated => {}
            Err(error) => return Err(error.into()),
        }

        credentials.token = None;
        atomic_json(&path, &credentials)?;
    }

    output.progress(format_args!("signed out of context {name}"));
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Ls => {
            let sessions: Vec<Session> = client.get(route::SESSIONS).await?;
            let mut table = Table::new("ID\tPERSON\tPROVIDER\tCLIENT\tEXPIRES\tREVOKED");
            for session in &sessions {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}\t{}",
                    session.id,
                    session.person,
                    session.provider_name,
                    or_dash(session.grant.as_ref().map(|grant| &grant.client_name)),
                    session.expires_at.timestamp(),
                    session.revoked_at.is_some()
                ));
            }

            output.table(&sessions, table)?;
        }
        Command::Revoke { id } => {
            let session: Session = client.post_empty(&route::session_revoke(&id)).await?;
            output.line(&session, session.id)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[derive(Args)]
pub(crate) struct SetupArgs {
    #[arg(
        long,
        help = "The name of the cluster's SSH gateway, such as ssh.acme.example"
    )]
    host: String,

    #[arg(long, help = "The gateway's port, when it isn't 22")]
    port: Option<u16>,
}

const SSH_PORT: u16 = 22;

// Makes the context's SSH key when it has none, certifies it for the session,
// and trusts the gateway's host key.
pub(crate) async fn setup(
    args: SetupArgs,
    context: Option<&str>,
    output: Output,
) -> Result<ExitCode> {
    let (name, _, credentials, _) = context::sign_in_credentials(context)?;
    let client = Client::https(&credentials)?;
    let key = context::ssh_key(&name)?;
    if !key.try_exists()? {
        if let Some(keys) = key.parent() {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(keys)?;
        }

        let status = Process::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-C"])
            .arg(format!("capsid-{name}"))
            .arg("-f")
            .arg(&key)
            .status()?;
        if !status.success() {
            return Err(Error::internal(format!("ssh-keygen exited with {status}")));
        }
    }

    let signed = certify(&client, &key).await?;
    let host_key: SshHostKey = client.get(route::CLUSTER_SSH_HOST_KEY).await?;
    trust(&known_host(&args.host, args.port), &host_key.public_key)?;
    output.progress(format_args!(
        "certified {} until {}",
        key.display(),
        signed.expires_at.timestamp()
    ));
    let mut stdout = output::stdout();
    writeln!(stdout, "Host {}", args.host)?;
    if let Some(port) = args.port {
        writeln!(stdout, "    Port {port}")?;
    }

    writeln!(stdout, "    IdentityFile {}", key.display())?;
    writeln!(
        stdout,
        "    CertificateFile {}",
        certificate_path(&key).display()
    )?;
    writeln!(stdout, "    IdentitiesOnly yes")?;
    Ok(ExitCode::SUCCESS)
}

fn certificate_path(key: &Path) -> PathBuf {
    let mut path = key.as_os_str().to_owned();
    path.push("-cert.pub");
    PathBuf::from(path)
}

// Writes the certificate of the key at `key` for the client's session.
async fn certify(client: &Client, key: &Path) -> Result<Signed> {
    let mut public = key.as_os_str().to_owned();
    public.push(".pub");
    let request = SshCertificateRequest {
        public_key: fs::read_to_string(PathBuf::from(public))?.trim().to_owned(),
    };
    let signed: Signed = client
        .post(route::CURRENT_SESSION_SSH_CERTIFICATE, &request)
        .await?;
    files::atomic_write(&certificate_path(key), |file| {
        file.write_all(signed.certificate.as_bytes())
    })?;
    Ok(signed)
}

// The name OpenSSH looks a gateway up as: `[host]:port` on another port than 22.
pub(crate) fn known_host(host: &str, port: Option<u16>) -> String {
    match port {
        Some(port) if port != SSH_PORT => format!("[{host}]:{port}"),
        _ => host.to_owned(),
    }
}

// Makes `key` the one key of `host` in `~/.ssh/known_hosts`.
fn trust(host: &str, key: &str) -> Result<()> {
    let home = env::var_os("HOME").ok_or_else(|| Error::invalid("set HOME to find ~/.ssh"))?;
    let directory = PathBuf::from(home).join(".ssh");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&directory)?;
    let linked = directory.join("known_hosts");
    // The replacement goes to the file a symlink points to, not over the link.
    let path = fs::canonicalize(&linked)
        .ignore_not_found()?
        .unwrap_or(linked);
    let known = fs::read_to_string(&path)
        .ignore_not_found()?
        .unwrap_or_default();
    let trusted = with_host_key(&known, host, key);
    if trusted != known {
        files::atomic_write(&path, |file| file.write_all(trusted.as_bytes()))?;
    }
    Ok(())
}

// The lines of `known`, with `key` in place of what they held for `host`.
fn with_host_key(known: &str, host: &str, key: &str) -> String {
    let mut lines = Vec::new();
    for line in known.lines() {
        let Some((hosts, rest)) = line.split_once(' ') else {
            lines.push(line.to_owned());
            continue;
        };
        let others: Vec<&str> = hosts.split(',').filter(|other| *other != host).collect();
        if !others.is_empty() {
            lines.push(format!("{} {rest}", others.join(",")));
        }
    }

    lines.push(format!("{host} {key}"));
    lines.join("\n") + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_new_host_key_replaces_the_old_one() {
        let known = "# mine\ngit.example ssh-ed25519 AAAA\n[ssh.example]:2222,other.example ssh-ed25519 OLD\n[ssh.example]:2222 ssh-rsa OLD";
        let trusted = with_host_key(known, "[ssh.example]:2222", "ssh-ed25519 NEW");
        assert_eq!(
            trusted,
            "# mine\ngit.example ssh-ed25519 AAAA\nother.example ssh-ed25519 OLD\n[ssh.example]:2222 ssh-ed25519 NEW\n"
        );
        assert_eq!(
            with_host_key(&trusted, "[ssh.example]:2222", "ssh-ed25519 NEW"),
            trusted
        );
    }
}
