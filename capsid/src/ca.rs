use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{files::atomic_write, millis, units::SECOND_MS};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, Name, RequestId,
    api::route,
    ca::{Authority, AuthoritySpec, AuthorityUpdate, Bundle, Kind, SignRequest, Signed},
};
use capsid_protocol::identity::{BUNDLE_FILE, CERTIFICATE_FILE, IssueRequest, Issued, KEY_FILE};
use clap::Subcommand;

use crate::{
    cli::parse,
    conversion::to_u32,
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Creates an authority that may certify only its domains and principals")]
    Create {
        name: Name,

        #[arg(long, default_value = "tls", help = "tls, or ssh for SSH certificates")]
        kind: Kind,

        #[arg(
            long = "domain",
            help = "A domain the authority certifies, with the names under it. Repeat for several"
        )]
        domains: Vec<String>,

        #[arg(
            long = "principal",
            help = "A user an SSH authority may certify. Repeat for several"
        )]
        principals: Vec<String>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long a certificate lives unless it asks otherwise: 24h for TLS, 8h for SSH by default"
        )]
        default_lifetime: Option<Duration>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "The longest a certificate may live: from 1h to 365d, 30d by default, for TLS; from 1h to 1d, 1d by default, for SSH"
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

    #[command(about = "Changes the lifetimes of certificates, or an SSH authority's principals")]
    Set {
        name: String,

        #[arg(long, value_parser = parse::duration)]
        default_lifetime: Option<Duration>,

        #[arg(long, value_parser = parse::duration)]
        max_lifetime: Option<Duration>,

        #[arg(
            long = "principal",
            help = "Replaces the users an SSH authority may certify. Repeat for several"
        )]
        principals: Vec<String>,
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

    #[command(about = "Signs an SSH user certificate for a public key and prints it")]
    Sign {
        name: String,

        #[arg(long, help = "The public key, such as ~/.ssh/id_ed25519.pub")]
        public_key: PathBuf,

        #[arg(
            long = "principal",
            required = true,
            help = "A user the certificate logs in as. Repeat for several"
        )]
        principals: Vec<String>,

        #[arg(long, value_parser = parse::duration)]
        lifetime: Option<Duration>,
    },

    #[command(
        about = "Prints what verifies the authority's certificates: PEM roots, or SSH public keys"
    )]
    Bundle {
        name: String,
    },
}

fn lifetime_seconds(lifetime: Duration) -> Result<u32> {
    let seconds = parse::seconds(lifetime, "--lifetime", 1..=u64::from(u32::MAX))?;
    to_u32(seconds, "--lifetime")
}

fn when(ms: u64) -> String {
    format!("{}s", ms / SECOND_MS)
}

fn write_files(directory: &Path, issued: &Issued) -> Result<()> {
    fs::create_dir_all(directory)?;
    if let Some(key) = &issued.key {
        atomic_write(&directory.join(KEY_FILE), |file| {
            file.write_all(key.as_bytes())
        })?;
    }

    for (name, contents) in [
        (CERTIFICATE_FILE, &issued.certificate),
        (BUNDLE_FILE, &issued.bundle),
    ] {
        atomic_write(&directory.join(name), |file| {
            file.write_all(contents.as_bytes())
        })?;
    }
    Ok(())
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            kind,
            domains,
            principals,
            default_lifetime,
            max_lifetime,
        } => {
            let spec = AuthoritySpec {
                name,
                kind,
                domains,
                principals,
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
            let request = IdempotentRequest {
                request_id: RequestId::new(),
            };
            let authority: Authority = client
                .post(&route::authority_rotate(&name), &request)
                .await?;
            output.describe(&authority)?;
        }
        Command::Set {
            name,
            default_lifetime,
            max_lifetime,
            principals,
        } => {
            let update = AuthorityUpdate {
                default_lifetime_ms: default_lifetime.map(millis),
                max_lifetime_ms: max_lifetime.map(millis),
                principals: (!principals.is_empty()).then_some(principals),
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
                lifetime_seconds: lifetime.map(lifetime_seconds).transpose()?,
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
        Command::Sign {
            name,
            public_key,
            principals,
            lifetime,
        } => {
            let request = SignRequest {
                public_key: fs::read_to_string(public_key)?,
                principals,
                lifetime_seconds: lifetime.map(lifetime_seconds).transpose()?,
            };
            let signed: Signed = client.post(&route::authority_sign(&name), &request).await?;
            output.show(&signed, |out| out.write_all(signed.certificate.as_bytes()))?;
        }
        Command::Bundle { name } => {
            let bundle: Bundle = client.get(&route::authority_bundle(&name)).await?;
            output.show(&bundle, |out| out.write_all(bundle.bundle.as_bytes()))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
