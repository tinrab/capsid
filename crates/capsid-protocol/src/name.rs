use std::borrow::Borrow;

use capsid_core::string_newtype;
use uuid::Uuid;

use crate::error::{Error, Result};

const MAX_LABEL_BYTES: usize = 63;

const MAX_NAME_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NameRule {
    // What the names are of, such as "a project name".
    what: &'static str,

    min_bytes: usize,

    max_bytes: usize,

    // Allowed besides letters and digits.
    punctuation: &'static str,

    uuid: bool,

    // As in a DNS label: lowercase letters, and a letter or digit at the end.
    label: bool,
}

impl NameRule {
    const fn new(what: &'static str, max_bytes: usize, punctuation: &'static str) -> Self {
        Self {
            what,
            min_bytes: 1,
            max_bytes,
            punctuation,
            uuid: true,
            label: false,
        }
    }

    pub const fn dns_label(what: &'static str) -> Self {
        Self {
            uuid: false,
            label: true,
            ..Self::new(what, MAX_LABEL_BYTES, "-")
        }
    }

    pub const fn at_least(self, min_bytes: usize) -> Self {
        Self { min_bytes, ..self }
    }

    fn allows(&self, value: &str) -> bool {
        let edge = |byte: Option<&u8>| byte.is_some_and(u8::is_ascii_alphanumeric);
        let bytes = value.as_bytes();
        (self.min_bytes..=self.max_bytes).contains(&bytes.len())
            && edge(bytes.first())
            && bytes.iter().all(|byte| {
                byte.is_ascii_alphanumeric() || self.punctuation.as_bytes().contains(byte)
            })
            && (!self.label || (edge(bytes.last()) && !bytes.iter().any(u8::is_ascii_uppercase)))
            && (self.uuid || Uuid::parse_str(value).is_err())
    }

    pub fn validate(&self, value: &str) -> Result<()> {
        if self.allows(value) {
            return Ok(());
        }

        let (letters, edges) = if self.label {
            ("lowercase letters", "starts and ends")
        } else {
            ("letters", "starts")
        };
        let uuid = if self.uuid { "" } else { ", and is no UUID" };
        Err(Error::invalid(format!(
            "{} has {} to {} {letters}, digits, or any of `{}`, {edges} with a letter or digit{uuid}",
            self.what, self.min_bytes, self.max_bytes, self.punctuation,
        )))
    }
}

pub const NAME: NameRule = NameRule {
    uuid: false,
    ..NameRule::new("a name", MAX_LABEL_BYTES, "-_")
};

// A name or a UUID.
pub const SELECTOR: NameRule = NameRule::new("a name or ID", MAX_NAME_BYTES, "-_");

pub const SECRET_NAME: NameRule = NameRule::new("a secret name", MAX_NAME_BYTES, "-_.");

pub const DURABLE_KEY: NameRule = NameRule::new("a durable key", MAX_NAME_BYTES, "-_.");

pub const IMAGE_ALIAS: NameRule = NameRule::new("an image alias", MAX_NAME_BYTES, "._:-");

// A file that the guest agent writes a secret or a credential to.
pub(crate) const FILE_NAME: NameRule = NameRule::new("a file name", MAX_NAME_BYTES, "-_.");

string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Name(String);
    error = Error;
}

capsid_core::sql_text!(Name);

impl Name {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        NAME.validate(&value)?;
        Ok(Self(value))
    }

    // A name written in Capsid's own code, such as a built-in role's.
    pub fn built_in(value: &'static str) -> Self {
        Self(value.to_owned())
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

capsid_core::sql_text!(SecretName);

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
