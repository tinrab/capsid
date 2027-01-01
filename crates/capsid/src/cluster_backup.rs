use std::{env, fs, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_model::{
    Validate as _,
    api::route,
    offsite::{
        Address, Backup, Credentials, DEFAULT_KEEP, DEFAULT_KEEP_DAYS, DEFAULT_REGION,
        DEFAULT_SCHEDULE, DEFAULT_VOLUME_KEEP, DEFAULT_VOLUME_SCHEDULE, Location, Offsite, Spec,
    },
    volume::backup::Policy,
};
use clap::{Args, Subcommand};

use crate::{
    cli::WaitArgs,
    output::{Output, Table},
    wait,
};

const ACCESS_KEY: &str = "AWS_ACCESS_KEY_ID";

const SECRET_KEY: &str = "AWS_SECRET_ACCESS_KEY";

// The first backup sends all that the cluster has.
const BACKUP_TIMEOUT: Duration = Duration::from_hours(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Back up the cluster to an S3 bucket on a schedule: the controllers' state, images, bundles, datasets, backups of volumes, objects of buckets, ledgers, and durables, encrypted with a key that the keyring keeps; the credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
    )]
    Set(SetArgs),

    #[command(about = "Show where the backups go, the newest one, and what they leave out")]
    Inspect,

    #[command(about = "Stop the backups; those in the bucket stay")]
    Unset,

    #[command(about = "Make a backup now, and wait for it")]
    Run {
        #[command(flatten)]
        wait: WaitArgs,
    },

    #[command(about = "List the backups in the bucket")]
    Ls,
}

// How to reach a bucket. Its credentials come from the environment, where other
// users of the machine don't see them.
#[derive(Args)]
pub(crate) struct BucketArgs {
    #[arg(
        long,
        value_name = "URL",
        help = "The URL of the S3 service, such as https://s3.example.com; without it, AWS"
    )]
    s3_endpoint: Option<String>,

    #[arg(long, value_name = "REGION", default_value = DEFAULT_REGION, help = "The bucket's region")]
    s3_region: String,

    #[arg(
        long,
        value_name = "FILE",
        help = "A PEM file of roots that the endpoint's certificate chains to, for a private CA"
    )]
    s3_ca_file: Option<PathBuf>,
}

impl BucketArgs {
    pub(crate) fn location(self, address: Address) -> Result<Location> {
        let roots = self
            .s3_ca_file
            .map(|path| {
                fs::read_to_string(&path).map_err(|error| {
                    Error::invalid(format!("{} can't be read", path.display())).with_source(error)
                })
            })
            .transpose()?;
        let location = Location {
            address,
            endpoint: self.s3_endpoint,
            region: self.s3_region,
            roots,
        };
        location.validate()?;
        Ok(location)
    }
}

pub(crate) fn credentials() -> Result<Credentials> {
    // The error of `env::var` would show a secret that isn't UTF-8.
    let variable = |name| {
        env::var_os(name)
            .and_then(|value| value.into_string().ok())
            .ok_or_else(|| {
                Error::invalid(format!(
                    "set {ACCESS_KEY} and {SECRET_KEY} to the credentials of the bucket"
                ))
            })
    };
    let credentials = Credentials {
        access_key: variable(ACCESS_KEY)?,
        secret_key: variable(SECRET_KEY)?,
    };
    credentials.validate()?;
    Ok(credentials)
}

#[derive(Args)]
pub(crate) struct SetArgs {
    #[arg(help = "The bucket and a prefix in it, as s3://BUCKET/PREFIX")]
    address: Address,

    #[command(flatten)]
    bucket: BucketArgs,

    #[arg(long, default_value = DEFAULT_SCHEDULE, help = "When to make a backup, as a cron pattern in UTC")]
    schedule: String,

    #[arg(long, default_value_t = DEFAULT_KEEP, help = "How many of the newest backups to keep")]
    keep: u16,

    #[arg(
        long,
        default_value_t = DEFAULT_KEEP_DAYS,
        help = "For how many days to keep the first backup of each day"
    )]
    keep_days: u16,

    #[arg(
        long,
        default_value = DEFAULT_VOLUME_SCHEDULE,
        help = "When to back up the volumes that have no schedule of their own, as a cron pattern in UTC"
    )]
    volume_schedule: String,

    #[arg(
        long,
        default_value_t = DEFAULT_VOLUME_KEEP,
        help = "How many of those backups of each volume to keep"
    )]
    volume_keep: u16,

    #[arg(
        long,
        conflicts_with_all = ["volume_schedule", "volume_keep"],
        help = "Leave out the volumes that have no schedule of their own"
    )]
    no_volumes: bool,
}

impl SetArgs {
    fn spec(self) -> Result<Spec> {
        let spec = Spec {
            location: self.bucket.location(self.address)?,
            credentials: credentials()?,
            schedule: self.schedule,
            keep: self.keep,
            keep_days: self.keep_days,
            volumes: (!self.no_volumes).then_some(Policy {
                schedule: self.volume_schedule,
                keep: self.volume_keep,
            }),
        };
        spec.validate()?;
        Ok(spec)
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Set(args) => {
            let offsite: Offsite = client.post(route::CLUSTER_BACKUP, &args.spec()?).await?;
            output.line(&offsite, &offsite.location.address)?;
        }
        Command::Inspect => {
            let offsite: Offsite = client.get(route::CLUSTER_BACKUP).await?;
            output.describe(&offsite)?;
        }
        Command::Unset => {
            let removed: Offsite = client.post_empty(route::CLUSTER_BACKUP_REMOVE).await?;
            output.line(&removed, &removed.location.address)?;
        }
        Command::Run { wait } => {
            let asked: Offsite = client.post_empty(route::CLUSTER_BACKUPS).await?;
            match wait.or(BACKUP_TIMEOUT) {
                Some(timeout) => {
                    let backup = made(client, timeout).await?;
                    output.line(&backup, summary(&backup))?;
                }
                None => output.line(&asked, &asked.location.address)?,
            }
        }
        Command::Ls => {
            let backups: Vec<Backup> = client.get(route::CLUSTER_BACKUPS).await?;
            let mut table = Table::new("NAME\tTIME\tFILES\tMIB\tSENT MIB\tMISSING");
            for backup in &backups {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}\t{}",
                    backup.name,
                    backup.name.at.timestamp(),
                    backup.files,
                    backup.bytes.div_ceil(MIB),
                    backup.sent_bytes.div_ceil(MIB),
                    backup.missing
                ));
            }

            output.table(&backups, table)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn summary(backup: &Backup) -> String {
    let made = format!(
        "backup {} has {} files, for which {} MiB were sent",
        backup.name,
        backup.files,
        backup.sent_bytes.div_ceil(MIB)
    );
    if backup.missing == 0 {
        return made;
    }
    format!(
        "{made}; it lacks {} files that no host has or could send, such as of {}",
        backup.missing,
        backup.lacks.join(", ")
    )
}

// Waits for the backup that was asked for. One that was under way already leaves
// the request in place.
async fn made(client: &Client, timeout: Duration) -> Result<Backup> {
    wait::until_changed(
        client,
        timeout,
        async || {
            let offsite: Offsite = client.get(route::CLUSTER_BACKUP).await?;
            if offsite.requested_at.is_some() {
                return Ok(None);
            }

            match offsite.failure {
                Some(failure) => Err(Error::conflict(format!(
                    "the backup failed: {}",
                    failure.reason
                ))),
                None => Ok(offsite.last),
            }
        },
        || "the backup isn't made yet; `capsid cluster backup inspect` shows when it is".into(),
    )
    .await
}
