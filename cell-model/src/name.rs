use uuid::Uuid;

use crate::error::{Error, Result};

pub const MAX_NAME_LEN: usize = 63;

pub const MAX_SELECTOR_LEN: usize = 128;

pub const MAX_SECRET_NAME_LEN: usize = 128;

pub const MAX_IMAGE_ALIAS_LEN: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NameRule {
    max_len: usize,

    punctuation: &'static [u8],

    uuid: bool,

    message: &'static str,
}

impl NameRule {
    pub fn validate(&self, value: &str) -> Result<()> {
        let bytes = value.as_bytes();
        if bytes.is_empty()
            || bytes.len() > self.max_len
            || !bytes[0].is_ascii_alphanumeric()
            || !bytes
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || self.punctuation.contains(byte))
            || (!self.uuid && Uuid::parse_str(value).is_ok())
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
    message: "names require 1 to 63 letters, digits, hyphens, or underscores, start with a letter or digit, and cannot be UUIDs",
};

pub const SELECTOR: NameRule = NameRule {
    max_len: MAX_SELECTOR_LEN,
    punctuation: b"-_",
    uuid: true,
    message: "selectors require a name or UUID of 1 to 128 letters, digits, hyphens, or underscores",
};

pub const SECRET_NAME: NameRule = NameRule {
    max_len: MAX_SECRET_NAME_LEN,
    punctuation: b"-_.",
    uuid: true,
    message: "secret names require 1 to 128 letters, digits, dots, hyphens, or underscores and start with a letter or digit",
};

pub const IMAGE_ALIAS: NameRule = NameRule {
    max_len: MAX_IMAGE_ALIAS_LEN,
    punctuation: b"._:-",
    uuid: true,
    message: "image aliases require 1 to 128 letters, digits, dots, colons, or hyphens and start with a letter or digit",
};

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
}
