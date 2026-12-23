use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{files::atomic_write, millis};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, Name, Selector,
    api::route,
    ca::{Authority, AuthoritySpec, AuthorityUpdate, Bundle, Kind, SignRequest, Signed},
};
use capsid_protocol::identity::{BUNDLE_FILE, CERTIFICATE_FILE, IssueRequest, Issued, KEY_FILE};
use clap::Subcommand;

use crate::{
    cli::{ConfirmArgs, RequestArgs, TargetArgs, parse},
    output::{Output, Table, joined, span},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create an authority that may certify only its domains and principals")]
    Create {
        name: Name,

        #[arg(long, default_value = "tls", help = "tls, or ssh for SSH certificates")]
        kind: Kind,

        #[arg(
            long = "domain",
            help = "A domain the authority certifies, with the names under it; repeat for several"
        )]
        domains: Vec<String>,

        #[arg(
            long = "principal",
            help = "A user an SSH authority may certify; repeat for several"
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

    #[command(about = "List the authorities")]
    Ls,

    #[command(about = "Show an authority with its roots")]
    Inspect(TargetArgs),

    #[command(about = "Make a new root; the bundle keeps the old one while its leaves live")]
    Rotate {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Change the lifetimes of certificates, or an SSH authority's principals")]
    Set {
        target: Selector,

        #[arg(long, value_parser = parse::duration, help = "How long a certificate lives unless it asks otherwise, such as 24h")]
        default_lifetime: Option<Duration>,

        #[arg(long, value_parser = parse::duration, help = "The longest a certificate may live, such as 30d")]
        max_lifetime: Option<Duration>,

        #[arg(
            long = "principal",
            help = "Replace the users an SSH authority may certify; repeat for several"
        )]
        principals: Vec<String>,
    },

    #[command(about = "Remove an authority and its root key, which needs --yes")]
    Rm {
        target: Selector,

        #[command(flatten)]
        confirm: ConfirmArgs,
    },

    #[command(about = "Issue a certificate for DNS names with a new key, or for the key of a CSR")]
    Issue {
        target: Selector,

        #[arg(
            long = "name",
            conflicts_with = "csr",
            required_unless_present = "csr",
            help = "A DNS name for the certificate; repeat for several"
        )]
        names: Vec<String>,

        #[arg(
            long,
            help = "A certificate signing request in PEM, whose key stays yours"
        )]
        csr: Option<PathBuf>,

        #[arg(long, value_parser = parse::duration, help = "How long the certificate lives, such as 8h; the authority's default without it")]
        lifetime: Option<Duration>,

        #[arg(
            long,
            help = "Write certificate.pem, key.pem, and bundle.pem here instead of printing them"
        )]
        output_dir: Option<PathBuf>,
    },

    #[command(about = "Sign an SSH user certificate for a public key and print it")]
    Sign {
        target: Selector,

        #[arg(long, help = "The public key, such as ~/.ssh/id_ed25519.pub")]
        public_key: PathBuf,

        #[arg(
            long = "principal",
            required = true,
            help = "A user the certificate logs in as; repeat for several"
        )]
        principals: Vec<String>,

        #[arg(long, value_parser = parse::duration, help = "How long the certificate lives, such as 8h; the authority's default without it")]
        lifetime: Option<Duration>,
    },

    #[command(
        about = "Print what verifies the authority's certificates: PEM roots, or SSH public keys"
    )]
    Bundle(TargetArgs),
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
            output.line(&authority, &authority.name)?;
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
                        joined(&authority.domains),
                        authority.roots.first().map_or(0, |root| root.number),
                        span(authority.default_lifetime_ms)
                    ),
                );
            }

            output.table(&authorities, table)?;
        }
        Command::Inspect(args) => {
            let authority: Authority = client.get(&route::authority(&args.target)).await?;
            output.describe(&authority)?;
        }
        Command::Rotate { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("authority rotation", output),
            };
            let authority: Authority = client
                .post(&route::authority_rotate(&target), &request)
                .await?;
            output.line(&authority, &authority.name)?;
        }
        Command::Set {
            target,
            default_lifetime,
            max_lifetime,
            principals,
        } => {
            let update = AuthorityUpdate {
                default_lifetime_ms: default_lifetime.map(millis),
                max_lifetime_ms: max_lifetime.map(millis),
                principals: (!principals.is_empty()).then_some(principals),
            };
            let authority: Authority = client.post(&route::authority(&target), &update).await?;
            output.line(&authority, &authority.name)?;
        }
        Command::Rm { target, confirm } => {
            confirm.require("the authority and its root key")?;
            let authority: Authority = client.post_empty(&route::authority_remove(&target)).await?;
            output.line(&authority, &authority.name)?;
        }
        Command::Issue {
            target,
            names,
            csr,
            lifetime,
            output_dir,
        } => {
            let request = IssueRequest {
                names,
                csr: csr.map(fs::read_to_string).transpose()?,
                lifetime_ms: lifetime.map(millis),
            };
            let issued: Issued = client
                .post(&route::authority_issue(&target), &request)
                .await?;
            match output_dir {
                Some(directory) => {
                    write_files(&directory, &issued)?;
                    output.written("certificate", &directory)?;
                }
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
            target,
            public_key,
            principals,
            lifetime,
        } => {
            let request = SignRequest {
                public_key: fs::read_to_string(public_key)?,
                principals,
                lifetime_ms: lifetime.map(millis),
            };
            let signed: Signed = client
                .post(&route::authority_sign(&target), &request)
                .await?;
            output.show(&signed, |out| out.write_all(signed.certificate.as_bytes()))?;
        }
        Command::Bundle(args) => {
            let bundle: Bundle = client.get(&route::authority_bundle(&args.target)).await?;
            output.show(&bundle, |out| out.write_all(bundle.bundle.as_bytes()))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
