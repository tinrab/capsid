use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Client, Credentials, Server, SignIn};
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    Name,
    api::{ALL_PROJECTS, route},
    oidc::{Provider, ProviderSpec, ProviderUpdate},
};
use clap::{Args, Subcommand};
use zeroize::Zeroizing;

use crate::{
    cli::parse,
    output::{self, Output, Table},
    token,
};

#[derive(Args)]
pub(crate) struct OidcArgs {
    #[arg(
        long,
        global = true,
        help = "A provider of the cluster, whose people may reach every project they hold a role in, rather than of the selected project"
    )]
    cluster: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Settings {
    #[arg(
        long = "scope",
        help = "A scope to ask for beside openid, email, and profile, such as groups; repeat for several"
    )]
    scopes: Vec<String>,

    #[arg(
        long,
        help = "The claim that names a person; email by default, which the provider must have verified"
    )]
    name_claim: Option<String>,

    #[arg(long, help = "The claim that lists a person's groups")]
    groups_claim: Option<String>,

    #[arg(
        long = "domain",
        help = "An email domain a person's name must end in, such as acme.example; repeat for several"
    )]
    domains: Vec<String>,

    #[arg(
        long,
        help = "PEM roots for a provider whose certificate a private CA signed"
    )]
    ca_file: Option<PathBuf>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long a session lasts, from 5m to 7d; 12h by default"
    )]
    session_ttl: Option<Duration>,
}

#[derive(Subcommand)]
enum Command {
    #[command(
        about = "Adds an OpenID Connect provider that people sign in through with `capsid login`; it must offer the device authorization grant"
    )]
    Create {
        name: Name,

        #[arg(long, help = "The issuer URL, exactly as the provider names itself")]
        issuer: String,

        #[arg(long)]
        client_id: String,

        #[arg(
            long,
            help = "A file holding the client secret, for a confidential client; it is sealed and never shown again"
        )]
        client_secret_file: Option<PathBuf>,

        #[command(flatten)]
        settings: Settings,
    },

    #[command(
        about = "Changes a provider; a list given replaces the old one, and an empty --groups-claim removes it"
    )]
    Set {
        target: String,

        #[arg(long)]
        client_id: Option<String>,

        #[arg(long)]
        client_secret_file: Option<PathBuf>,

        #[arg(
            long,
            conflicts_with = "ca_file",
            help = "Trust only the platform's roots"
        )]
        no_ca_file: bool,

        #[command(flatten)]
        settings: Settings,
    },

    Ls,

    Inspect {
        target: String,
    },

    #[command(about = "Removes a provider, its sessions, and the grants to its people and groups")]
    Rm {
        target: String,
    },

    #[command(
        about = "Writes what a person needs for `capsid login FILE`: the cluster's CA, its controllers, and the provider; it holds no secret"
    )]
    SignInFile {
        target: String,

        #[arg(long, help = "Where to write the file; standard output by default")]
        output: Option<PathBuf>,

        #[arg(long = "server", value_parser = token::parse_server, help = "A controller's network API as NODE=HOST:PORT; by default the controllers that answer")]
        servers: Vec<Server>,
    },
}

fn read_secret(path: &Path) -> Result<String> {
    let secret = Zeroizing::new(fs::read_to_string(path)?);
    Ok(secret.trim_end_matches(['\r', '\n']).to_owned())
}

fn read_roots(path: &Path) -> Result<String> {
    Ok(fs::read_to_string(path)?)
}

pub(crate) async fn run(args: OidcArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let OidcArgs { cluster, command } = args;
    let of_cluster;
    let client = if cluster {
        of_cluster = client.clone().in_project(Some(ALL_PROJECTS.to_owned()));
        &of_cluster
    } else {
        client
    };
    match command {
        Command::Create {
            name,
            issuer,
            client_id,
            client_secret_file,
            settings,
        } => {
            let spec = ProviderSpec {
                name,
                issuer,
                client_id,
                client_secret: client_secret_file.as_deref().map(read_secret).transpose()?,
                scopes: settings.scopes,
                name_claim: settings.name_claim,
                groups_claim: settings.groups_claim,
                domains: settings.domains,
                roots: settings.ca_file.as_deref().map(read_roots).transpose()?,
                session_ttl_ms: settings.session_ttl.map(millis),
            };
            let provider: Provider = client.post(route::OIDC_PROVIDERS, &spec).await?;
            output.describe(&provider)?;
        }
        Command::Set {
            target,
            client_id,
            client_secret_file,
            no_ca_file,
            settings,
        } => {
            let roots = match (no_ca_file, settings.ca_file) {
                (true, _) => Some(String::new()),
                (false, path) => path.as_deref().map(read_roots).transpose()?,
            };
            let update = ProviderUpdate {
                client_id,
                client_secret: client_secret_file.as_deref().map(read_secret).transpose()?,
                scopes: (!settings.scopes.is_empty()).then_some(settings.scopes),
                name_claim: settings.name_claim,
                groups_claim: settings.groups_claim,
                domains: (!settings.domains.is_empty()).then_some(settings.domains),
                roots,
                session_ttl_ms: settings.session_ttl.map(millis),
            };
            let provider: Provider = client.post(&route::oidc_provider(&target), &update).await?;
            output.describe(&provider)?;
        }
        Command::Ls => {
            let providers: Vec<Provider> = client.get(route::OIDC_PROVIDERS).await?;
            let mut table = Table::new("NAME\tOWNER\tISSUER\tCLIENT ID\tNAME CLAIM");
            for provider in &providers {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    provider.name,
                    provider.project_name.as_deref().unwrap_or("cluster"),
                    provider.issuer,
                    provider.client_id,
                    provider.name_claim
                ));
            }

            output.table(&providers, table)?;
        }
        Command::Inspect { target } => {
            let provider: Provider = client.get(&route::oidc_provider(&target)).await?;
            output.describe(&provider)?;
        }
        Command::Rm { target } => {
            let provider: Provider = client
                .post_empty(&route::oidc_provider_remove(&target))
                .await?;
            output.describe(&provider)?;
        }
        Command::SignInFile {
            target,
            output: path,
            servers,
        } => {
            let provider: Provider = client.get(&route::oidc_provider(&target)).await?;
            let mut file = Credentials::new(
                token::cluster_ca(client).await?,
                token::servers(client, servers).await?,
                String::new(),
                None,
            );
            file.sign_in = Some(SignIn {
                provider: provider.name.to_string(),
                project: provider.project_name,
            });
            if let Some(path) = path {
                file.write(&path)?;
                output.progress(format_args!("sign-in file written to {}", path.display()));
            } else {
                let mut stdout = output::stdout();
                serde_json::to_writer_pretty(&mut stdout, &file)?;
                writeln!(stdout)?;
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}
