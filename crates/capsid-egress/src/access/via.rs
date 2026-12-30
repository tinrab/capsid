use capsid_model::{InstanceId, SecretName};
use serde::{Deserialize, Serialize};

use crate::{
    access::Destination,
    error::{Error, Result},
};

const MAX_USERNAME_BYTES: usize = 256;

const INSTANCE: &str = "{instance}";

// The HTTP proxy that everything a policy reaches goes through.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Via {
    pub proxy: Destination,

    // Whether the proxy itself is spoken to over TLS.
    #[serde(default)]
    pub tls: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login: Option<Login>,
}

impl Via {
    pub(crate) fn validate(&self) -> Result<()> {
        self.login.as_ref().map_or(Ok(()), Login::validate)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    // `{instance}` in it stands for the sandbox's ID.
    pub username: String,

    pub secret: SecretName,
}

impl Login {
    fn validate(&self) -> Result<()> {
        let name = self.username.replace(INSTANCE, "");
        if self.username.is_empty()
            || self.username.len() > MAX_USERNAME_BYTES
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_graphic() && !b":{}".contains(&byte))
        {
            return Err(Error::invalid(format!(
                "a proxy's username is 1 to {MAX_USERNAME_BYTES} visible ASCII characters without a colon, and only {INSTANCE} in braces"
            )));
        }
        Ok(())
    }

    // Proxies that read parameters from the username often split it at dashes.
    pub(crate) fn username(&self, instance: InstanceId) -> String {
        self.username
            .replace(INSTANCE, &instance.as_uuid().simple().to_string())
    }
}
