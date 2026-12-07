use std::{borrow::Borrow, fmt, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{Error, Result};

const MAX_NAME_LEN: usize = 63;

const MAX_SELECTOR_LEN: usize = 128;

const MAX_SECRET_NAME_LEN: usize = 128;

const MAX_IMAGE_ALIAS_LEN: usize = 128;

const MAX_DURABLE_KEY_LEN: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NameRule {
    max_len: usize,

    punctuation: &'static [u8],

    uuid: bool,

    lowercase: bool,

    message: &'static str,
}

impl NameRule {
    pub(crate) const fn dns_label(message: &'static str) -> Self {
        Self {
            max_len: MAX_NAME_LEN,
            punctuation: b"-",
            uuid: false,
            lowercase: true,
            message,
        }
    }

    pub fn validate(&self, value: &str) -> Result<()> {
        let bytes = value.as_bytes();
        if bytes.is_empty()
            || bytes.len() > self.max_len
            || !bytes[0].is_ascii_alphanumeric()
            || !bytes
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || self.punctuation.contains(byte))
            || (!self.uuid && Uuid::parse_str(value).is_ok())
            || (self.lowercase && bytes.iter().any(u8::is_ascii_uppercase))
        {
            return Err(Error::invalid(self.message));
        }
        Ok(())
    }
}

pub const NAME: NameRule = NameRule {
    max_len: MAX_NAME_LEN,
    punctuation: b"-_",
    uuid: false,
    lowercase: false,
    message: "names require 1 to 63 letters, digits, hyphens, or underscores, start with a letter or digit, and cannot be UUIDs",
};

pub const SELECTOR: NameRule = NameRule {
    max_len: MAX_SELECTOR_LEN,
    punctuation: b"-_",
    uuid: true,
    lowercase: false,
    message: "selectors require a name or UUID of 1 to 128 letters, digits, hyphens, or underscores",
};

pub const SECRET_NAME: NameRule = NameRule {
    max_len: MAX_SECRET_NAME_LEN,
    punctuation: b"-_.",
    uuid: true,
    lowercase: false,
    message: "secret names require 1 to 128 letters, digits, dots, hyphens, or underscores and start with a letter or digit",
};

pub const DURABLE_KEY: NameRule = NameRule {
    max_len: MAX_DURABLE_KEY_LEN,
    punctuation: b"-_.",
    uuid: true,
    lowercase: false,
    message: "durable sandbox keys require 1 to 128 letters, digits, dots, hyphens, or underscores and start with a letter or digit",
};

pub const IMAGE_ALIAS: NameRule = NameRule {
    max_len: MAX_IMAGE_ALIAS_LEN,
    punctuation: b"._:-",
    uuid: true,
    lowercase: false,
    message: "image aliases require 1 to 128 letters, digits, dots, colons, or hyphens and start with a letter or digit",
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Name(String);

impl Name {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        NAME.validate(&value)?;
        Ok(Self(value))
    }

    pub fn workload_run(id: Uuid) -> Self {
        Self(format!("wl-{id}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Name {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::create(value)
    }
}

impl From<Name> for String {
    fn from(name: Name) -> Self {
        name.0
    }
}

impl FromStr for Name {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::create(value)
    }
}

impl AsRef<str> for Name {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for Name {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl PartialEq<str> for Name {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for Name {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for Name {
    fn eq(&self, other: &String) -> bool {
        &self.0 == other
    }
}

impl PartialEq<Name> for String {
    fn eq(&self, other: &Name) -> bool {
        *self == other.0
    }
}

impl PartialEq<Name> for &str {
    fn eq(&self, other: &Name) -> bool {
        *self == other.0
    }
}

impl fmt::Display for Name {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for Name {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        self.0.to_sql()
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for Name {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        value
            .as_str()?
            .parse()
            .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_names_reject_uuids_punctuation_and_overlong_values() {
        assert!(NAME.validate("web-1_a").is_ok());
        for value in [
            "",
            "-web",
            "web.1",
            &"a".repeat(64),
            &Uuid::new_v4().to_string(),
        ] {
            assert!(NAME.validate(value).is_err(), "{value}");
        }
        assert!(SELECTOR.validate(&Uuid::new_v4().to_string()).is_ok());
        assert!(SECRET_NAME.validate("db.password").is_ok());
        assert!(IMAGE_ALIAS.validate("app:latest").is_ok());
    }

    #[test]
    fn test_name_validates_on_create_parse_and_deserialize() {
        assert_eq!(
            Name::create("web-1").map(String::from).ok(),
            Some("web-1".into())
        );
        assert!("web.1".parse::<Name>().is_err());
        let run = Name::workload_run(Uuid::new_v4());
        assert!(NAME.validate(run.as_str()).is_ok());
        assert!(serde_json::from_str::<Name>("\"-web\"").is_err());
        assert_eq!(
            serde_json::to_string(&Name::create("web").ok()).ok(),
            Some("\"web\"".into())
        );
    }
}
