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
    fn test_a_refusal_says_what_the_rule_allows() {
        let message = |rule: NameRule| {
            rule.validate("")
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default()
        };
        assert_eq!(
            message(NAME),
            "a name has 1 to 63 letters, digits, or any of `-_`, starts with a letter or digit, and is no UUID"
        );
        assert_eq!(
            message(NameRule::dns_label("a bucket's name").at_least(3)),
            "a bucket's name has 3 to 63 lowercase letters, digits, or any of `-`, starts and ends with a letter or digit, and is no UUID"
        );
    }

    #[test]
    fn test_labels_are_lowercase_and_end_with_a_letter_or_digit() {
        let label = NameRule::dns_label("a label");
        assert!(label.validate("team-a").is_ok());
        for value in ["Team", "team_a", "-team", "team-", ""] {
            assert!(label.validate(value).is_err(), "{value}");
        }
        assert!(label.at_least(3).validate("ab").is_err());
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
