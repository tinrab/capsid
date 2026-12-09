use std::borrow::Borrow;

use capsid_core::string_newtype;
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

    // A DNS label also ends with a letter or digit.
    alphanumeric_end: bool,

    message: &'static str,
}

impl NameRule {
    pub(crate) const fn dns_label(message: &'static str) -> Self {
        Self {
            max_len: MAX_NAME_LEN,
            punctuation: b"-",
            uuid: false,
            lowercase: true,
            alphanumeric_end: true,
            message,
        }
    }

    pub fn validate(&self, value: &str) -> Result<()> {
        let bytes = value.as_bytes();
        if bytes.is_empty()
            || bytes.len() > self.max_len
            || !bytes[0].is_ascii_alphanumeric()
            || (self.alphanumeric_end && !bytes[bytes.len() - 1].is_ascii_alphanumeric())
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
    alphanumeric_end: false,
    message: "names require 1 to 63 letters, digits, hyphens, or underscores, start with a letter or digit, and cannot be UUIDs",
};

pub const SELECTOR: NameRule = NameRule {
    max_len: MAX_SELECTOR_LEN,
    punctuation: b"-_",
    uuid: true,
    lowercase: false,
    alphanumeric_end: false,
    message: "selectors require a name or UUID of 1 to 128 letters, digits, hyphens, or underscores",
};

pub const SECRET_NAME: NameRule = NameRule {
    max_len: MAX_SECRET_NAME_LEN,
    punctuation: b"-_.",
    uuid: true,
    lowercase: false,
    alphanumeric_end: false,
    message: "secret names require 1 to 128 letters, digits, dots, hyphens, or underscores and start with a letter or digit",
};

pub const DURABLE_KEY: NameRule = NameRule {
    max_len: MAX_DURABLE_KEY_LEN,
    punctuation: b"-_.",
    uuid: true,
    lowercase: false,
    alphanumeric_end: false,
    message: "durable sandbox keys require 1 to 128 letters, digits, dots, hyphens, or underscores and start with a letter or digit",
};

pub const IMAGE_ALIAS: NameRule = NameRule {
    max_len: MAX_IMAGE_ALIAS_LEN,
    punctuation: b"._:-",
    uuid: true,
    lowercase: false,
    alphanumeric_end: false,
    message: "image aliases require 1 to 128 letters, digits, dots, colons, or hyphens and start with a letter or digit",
};

string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Name(String);
    error = Error;
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(Name);

impl Name {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        NAME.validate(&value)?;
        Ok(Self(value))
    }

    pub fn workload_run(id: Uuid) -> Self {
        Self(format!("wl-{id}"))
    }
}

string_newtype! {
    // A record named by its name or ID.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Selector(String);
    error = Error;
}

impl Selector {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        SELECTOR.validate(&value)?;
        Ok(Self(value))
    }
}

string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct SecretName(String);
    error = Error;
}

impl SecretName {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        SECRET_NAME.validate(&value)?;
        Ok(Self(value))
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
    fn test_selectors_and_secret_names_validate_when_parsed() {
        assert!(Uuid::new_v4().to_string().parse::<Selector>().is_ok());
        assert!("web.1".parse::<Selector>().is_err());
        assert!("db.password".parse::<SecretName>().is_ok());
        assert!(".hidden".parse::<SecretName>().is_err());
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
