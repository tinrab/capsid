use std::{
    fs,
    io::Write,
    os::unix::fs::OpenOptionsExt as _,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{millis, units::SECOND_MS};
use capsid_error::{Error, Result};
use capsid_model::{
    Name,
    api::route,
    ca::{Authority, AuthoritySpec, AuthorityUpdate, Bundle, Kind},
};
use capsid_protocol::identity::{BUNDLE_FILE, CERTIFICATE_FILE, IssueRequest, Issued, KEY_FILE};
use clap::Subcommand;

use crate::{
    cli::parse,
    output::{Output, Table},
};

const KEY_MODE: u32 = 0o600;

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Creates a TLS authority whose root may certify only its domains")]
    Create {
        name: Name,

        #[arg(
            long = "domain",
            required = true,
            help = "A domain the authority certifies, with the names under it. Repeat for several"
        )]
        domains: Vec<String>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long a certificate lives unless it asks otherwise, 24h by default"
        )]
        default_lifetime: Option<Duration>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "The longest a certificate may live, from 1h to 365d, 30d by default"
        )]
        max_lifetime: Option<Duration>,
    },

    Ls,

    Inspect {
        name: String,
    },

    #[command(about = "Makes a new root; the bundle keeps the old one while its leaves live")]
    Rotate {
        name: String,
    },

    #[command(about = "Changes the default and longest lifetime of certificates")]
    Set {
        name: String,

        #[arg(long, value_parser = parse::duration)]
        default_lifetime: Option<Duration>,

        #[arg(long, value_parser = parse::duration)]
        max_lifetime: Option<Duration>,
    },

    #[command(about = "Removes an authority and its root key")]
    Rm {
        name: String,
    },

    #[command(about = "Issues a certificate for DNS names with a new key, or for the key of a CSR")]
    Issue {
        name: String,

        #[arg(
            long = "name",
            conflicts_with = "csr",
            required_unless_present = "csr",
            help = "A DNS name for the certificate. Repeat for several"
        )]
        names: Vec<String>,

        #[arg(
            long,
            help = "A certificate signing request in PEM, whose key stays yours"
        )]
        csr: Option<PathBuf>,

        #[arg(long, value_parser = parse::duration)]
        lifetime: Option<Duration>,

        #[arg(
            long,
            help = "Writes certificate.pem, key.pem, and bundle.pem here instead of printing them"
        )]
        output_dir: Option<PathBuf>,
    },

    #[command(about = "Prints the roots that verify the authority's certificates, in PEM")]
    Bundle {
        name: String,
    },
}

fn seconds(duration: Duration) -> Result<u32> {
    u32::try_from(duration.as_secs())
        .map_err(|error| Error::out_of_range("the certificate lifetime").with_source(error))
}

fn when(ms: u64) -> String {
    format!("{}s", ms / SECOND_MS)
}

fn write_files(directory: &Path, issued: &Issued) -> Result<()> {
    fs::create_dir_all(directory)?;
    if let Some(key) = &issued.key {
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(KEY_MODE)
            .open(directory.join(KEY_FILE))?
            .write_all(key.as_bytes())?;
    }

    fs::write(directory.join(CERTIFICATE_FILE), &issued.certificate)?;
    fs::write(directory.join(BUNDLE_FILE), &issued.bundle)?;
    Ok(())
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            domains,
            default_lifetime,
            max_lifetime,
        } => {
            let spec = AuthoritySpec {
                name,
                kind: Kind::Tls,
                domains,
                default_lifetime_ms: default_lifetime.map(millis),
                max_lifetime_ms: max_lifetime.map(millis),
            };
            let authority: Authority = client.post(route::AUTHORITIES, &spec).await?;
            output.describe(&authority)?;
        }
        Command::Ls => {
            let authorities: Vec<Authority> = client.get(route::AUTHORITIES).await?;
            let mut table = Table::listing(client, "NAME\tKIND\tDOMAINS\tROOT\tLIFETIME").await?;
            for authority in &authorities {
                table.project_row(
                    authority.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        authority.name,
                        authority.kind,
                        authority.domains.join(","),
                        authority.roots.first().map_or(0, |root| root.number),
                        when(authority.default_lifetime_ms)
                    ),
                );
            }

            output.table(&authorities, table)?;
        }
        Command::Inspect { name } => {
            let authority: Authority = client.get(&route::authority(&name)).await?;
            output.describe(&authority)?;
        }
        Command::Rotate { name } => {
            let authority: Authority = client.post_empty(&route::authority_rotate(&name)).await?;
            output.describe(&authority)?;
        }
        Command::Set {
            name,
            default_lifetime,
            max_lifetime,
        } => {
            let update = AuthorityUpdate {
                default_lifetime_ms: default_lifetime.map(millis),
                max_lifetime_ms: max_lifetime.map(millis),
            };
            let authority: Authority = client.post(&route::authority(&name), &update).await?;
            output.describe(&authority)?;
        }
        Command::Rm { name } => {
            let authority: Authority = client.post_empty(&route::authority_remove(&name)).await?;
            output.describe(&authority)?;
        }
        Command::Issue {
            name,
            names,
            csr,
            lifetime,
            output_dir,
        } => {
            let request = IssueRequest {
                names,
                csr: csr.map(fs::read_to_string).transpose()?,
                lifetime_seconds: lifetime.map(seconds).transpose()?,
            };
            let issued: Issued = client
                .post(&route::authority_issue(&name), &request)
                .await?;
            match output_dir {
                Some(directory) => write_files(&directory, &issued)?,
                None => output.show(&issued, |out| {
                    out.write_all(issued.certificate.as_bytes())?;
                    match &issued.key {
                        Some(key) => out.write_all(key.as_bytes()),
                        None => Ok(()),
                    }
                })?,
            }
        }
        Command::Bundle { name } => {
            let bundle: Bundle = client.get(&route::authority_bundle(&name)).await?;
            output.show(&bundle, |out| out.write_all(bundle.bundle.as_bytes()))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
