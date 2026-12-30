use std::{
    fmt::{self, Formatter},
    str::FromStr,
};

use capsid_core::{range, text_serde};
use jiff::{civil::DateTime, tz::TimeZone};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{
    Validate,
    certificate::check_roots,
    error::{Error, Result},
    job::schedule::Schedule,
    time::UnixMillis,
    volume::backup::Policy,
    web_url::{HTTP_OR_HTTPS, web_url},
};

const SCHEME: &str = "s3://";

const MAX_PREFIX_BYTES: usize = 256;

const MAX_REGION_BYTES: usize = 64;

const MAX_CREDENTIAL_BYTES: usize = 1024;

const MAX_KEEP: u16 = 1000;

const MAX_KEEP_DAYS: u16 = 3650;

pub const DEFAULT_REGION: &str = "us-east-1";

pub const DEFAULT_SCHEDULE: &str = "0 * * * *";

pub const DEFAULT_KEEP: u16 = 48;

pub const DEFAULT_KEEP_DAYS: u16 = 30;

pub const DEFAULT_VOLUME_SCHEDULE: &str = "0 2 * * *";

pub const DEFAULT_VOLUME_KEEP: u16 = 7;

// How an era is written in the name of a backup, so that names sort by age.
const ERA_DIGITS: usize = 12;

const TIME_FORMAT: &str = "%Y%m%dT%H%M%SZ";

// A bucket and where in it the backups are, as `s3://BUCKET/PREFIX`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Address {
    pub bucket: String,

    // Without a slash at either end; empty for the whole bucket.
    pub prefix: String,
}

text_serde!(Address);

impl Address {
    // The key of the object that is `name` below the prefix.
    pub fn key(&self, name: &str) -> String {
        if self.prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{}/{name}", self.prefix)
        }
    }
}

impl fmt::Display for Address {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "{SCHEME}{}", self.bucket)?;
        if !self.prefix.is_empty() {
            write!(formatter, "/{}", self.prefix)?;
        }
        Ok(())
    }
}

impl FromStr for Address {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid(
                "an address of backups is s3://BUCKET/PREFIX, whose prefix has letters, digits, `-`, `_`, `.`, and `/`",
            )
        };
        let rest = value.strip_prefix(SCHEME).ok_or_else(invalid)?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        let prefix = prefix.trim_end_matches('/');
        let named = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
        let valid_bucket = (3..=63).contains(&bucket.len())
            && bucket.bytes().all(named)
            && bucket.starts_with(|first: char| first.is_ascii_alphanumeric());
        let valid_prefix = prefix.is_empty()
            || prefix.len() <= MAX_PREFIX_BYTES
                && prefix
                    .split('/')
                    .all(|part| !matches!(part, "" | "." | "..") && part.bytes().all(named));
        if !valid_bucket || !valid_prefix {
            return Err(invalid());
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
        })
    }
}

// Where the backups are, for whoever has the credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Location {
    pub address: Address,

    // The URL of the S3 service; AWS without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    pub region: String,

    // Roots in PEM that the endpoint's certificate chains to, for a private CA.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roots: Option<String>,
}

impl Location {
    pub fn endpoint(&self) -> Result<Option<Url>> {
        self.endpoint
            .as_deref()
            .map(|endpoint| web_url("an S3 endpoint", endpoint, HTTP_OR_HTTPS))
            .transpose()
    }
}

impl Validate for Location {
    fn validate(&self) -> Result<()> {
        self.endpoint()?;
        let valid_region = (1..=MAX_REGION_BYTES).contains(&self.region.len())
            && self
                .region
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
        if !valid_region {
            return Err(Error::invalid(format!(
                "a region has at most {MAX_REGION_BYTES} letters, digits, and hyphens"
            )));
        }

        if let Some(roots) = &self.roots {
            check_roots(roots)?;
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub access_key: String,

    pub secret_key: String,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Credentials")
            .field("access_key", &self.access_key)
            .finish_non_exhaustive()
    }
}

impl Validate for Credentials {
    fn validate(&self) -> Result<()> {
        for value in [&self.access_key, &self.secret_key] {
            if value.is_empty()
                || value.len() > MAX_CREDENTIAL_BYTES
                || !value.bytes().all(|byte| byte.is_ascii_graphic())
            {
                return Err(Error::invalid(format!(
                    "the access key and the secret key of a bucket are 1 to {MAX_CREDENTIAL_BYTES} visible ASCII characters"
                )));
            }
        }
        Ok(())
    }
}

// The backups of the whole cluster, as the operator sets them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub location: Location,

    pub credentials: Credentials,

    // A cron pattern, in UTC.
    pub schedule: String,

    // How many of the newest backups stay, and for how many days the first one of
    // each day does.
    pub keep: u16,

    pub keep_days: u16,

    // How volumes that have no backups of their own are backed up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<Policy>,
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        self.location.validate()?;
        self.credentials.validate()?;
        Schedule::create(&self.schedule, None)?;
        range::check("keep", self.keep, 1..=MAX_KEEP)?;
        range::check("keep_days", self.keep_days, 0..=MAX_KEEP_DAYS)?;
        if let Some(volumes) = &self.volumes {
            volumes.validate()?;
        }
        Ok(())
    }
}

// What the API shows of them, without the secret key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offsite {
    pub location: Location,

    pub access_key: String,

    pub schedule: String,

    pub keep: u16,

    pub keep_days: u16,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<Policy>,

    // When somebody asked for one outside the schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_at: Option<UnixMillis>,

    // The newest backup that is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Backup>,

    // Why the last try failed, until one succeeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,

    // Why the leader makes none, such as a sealed keyring.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle: Option<String>,

    // Volumes that no backup can have, as `PROJECT/NAME`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub without_backup: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub at: UnixMillis,

    pub reason: String,
}

// What a backup is called in the bucket: the era of the controllers that made it,
// and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BackupName {
    pub era: u64,

    pub at: UnixMillis,
}

text_serde!(BackupName);

impl BackupName {
    // Names have no parts of a second.
    pub fn new(era: u64, at: UnixMillis) -> Self {
        Self {
            era,
            at: UnixMillis::from_secs(at.as_secs()),
        }
    }
}

impl fmt::Display for BackupName {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let at = self.at.to_jiff().ok_or(fmt::Error)?;
        write!(
            formatter,
            "{:0ERA_DIGITS$}-{}",
            self.era,
            at.strftime(TIME_FORMAT)
        )
    }
}

impl FromStr for BackupName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || Error::invalid("not the name of a cluster's backup");
        let (era, at) = value.split_once('-').ok_or_else(invalid)?;
        if era.len() != ERA_DIGITS || !era.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }

        let at = DateTime::strptime(TIME_FORMAT, at)
            .and_then(|at| TimeZone::UTC.to_timestamp(at))
            .map_err(|error| invalid().with_source(error))?;
        Ok(Self {
            era: era.parse().map_err(|error| invalid().with_source(error))?,
            at: UnixMillis::from_jiff(at).ok_or_else(invalid)?,
        })
    }
}

// One backup, as its index in the bucket says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backup {
    pub name: BackupName,

    // The files it has, and what they take together.
    pub files: u64,

    pub bytes: u64,

    // What of it wasn't in the bucket yet.
    pub sent_bytes: u64,

    // Files that records name and no host had.
    pub missing: u64,

    // Some of what they belong to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lacks: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_names_sort_by_era_and_time_and_an_address_stays_below_its_prefix() -> Result<()> {
        let name = |era, secs| BackupName::new(era, UnixMillis::from_secs(secs));
        let old = name(9, 1_900_000_000);
        let new = name(10, 1_800_000_000);
        assert!(old.to_string() < new.to_string());
        assert_eq!(new.to_string().parse::<BackupName>()?, new);

        let address: Address = "s3://acme-capsid/prod/".parse()?;
        assert_eq!(address.key("capsid.json"), "prod/capsid.json");
        assert_eq!(address.to_string(), "s3://acme-capsid/prod");
        for refused in [
            "s3://b/x",
            "https://acme",
            "s3://acme/../x",
            "s3://acme/a//b",
        ] {
            assert!(refused.parse::<Address>().is_err(), "{refused}");
        }
        Ok(())
    }
}
