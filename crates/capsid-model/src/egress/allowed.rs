use std::{collections::BTreeSet, fmt, num::NonZeroU16, str::FromStr};

use capsid_core::is_default;
use capsid_protocol::is_environment_name;
use serde::{Deserialize, Serialize};

use crate::{
    SecretName, Validate,
    egress::{
        form::CredentialForm,
        host::{self, HostPattern, Hostname},
    },
    error::{Error, Result},
};

pub const HTTPS_PORT: NonZeroU16 = NonZeroU16::new(443).unwrap();

pub const MAX_SECRETS: usize = 32;

pub const MAX_HOSTS: usize = 64;

// `HOST[:PORT]`: a host that programs may reach, or with `*.` in front every
// host below it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AllowedHost {
    pub host: HostPattern,

    pub port: NonZeroU16,
}

capsid_core::text_serde!(AllowedHost);

impl AllowedHost {
    // Whether it includes everything that `other` does.
    pub fn covers(&self, other: &Self) -> bool {
        self.port == other.port && self.host.includes(&other.host)
    }
}

impl fmt::Display for AllowedHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.host.fmt(formatter)?;
        write_port(formatter, self.port)
    }
}

impl FromStr for AllowedHost {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => (host, host::port(port)?),
            None => (value, HTTPS_PORT),
        };
        Ok(Self {
            host: HostPattern::create(host)?,
            port,
        })
    }
}

// `[ENV=]SECRET@HOST[:PORT][:FORM]`: a host at which Capsid adds the secret to
// each request, outside the sandbox. With `ENV`, that variable has a
// placeholder in the sandbox, for programs that don't start without one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SecretHost {
    pub variable: Option<String>,

    pub secret: SecretName,

    pub host: Hostname,

    pub port: NonZeroU16,

    pub form: CredentialForm,
}

capsid_core::text_serde!(SecretHost);

impl fmt::Display for SecretHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(variable) = &self.variable {
            write!(formatter, "{variable}=")?;
        }

        write!(formatter, "{}@{}", self.secret, self.host)?;
        write_port(formatter, self.port)?;
        if self.form != CredentialForm::default() {
            write!(formatter, ":{}", self.form)?;
        }
        Ok(())
    }
}

impl FromStr for SecretHost {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (left, right) = value.split_once('@').ok_or_else(|| {
            Error::invalid(format!(
                "a secret at a host is [ENV=]SECRET@HOST[:PORT][:FORM]: {value}"
            ))
        })?;
        let (variable, secret) = match left.split_once('=') {
            Some((variable, secret)) => {
                if !is_environment_name(variable) {
                    return Err(Error::invalid(format!(
                        "not the name of a variable: {variable:?}"
                    )));
                }

                (Some(variable.to_owned()), secret)
            }
            None => (None, left),
        };
        let (host, options) = match right.split_once(':') {
            Some((host, options)) => (host, Some(options)),
            None => (right, None),
        };
        // A form starts with a letter, so the first option alone says which of
        // the two it is.
        let (port, form) = match options {
            Some(options) if options.starts_with(|first: char| first.is_ascii_digit()) => {
                match options.split_once(':') {
                    Some((port, form)) => (Some(port), Some(form)),
                    None => (Some(options), None),
                }
            }
            form => (None, form),
        };
        Ok(Self {
            variable,
            secret: secret.parse()?,
            host: host.parse()?,
            port: port.map(host::port).transpose()?.unwrap_or(HTTPS_PORT),
            form: form
                .map(CredentialForm::from_str)
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

fn write_port(formatter: &mut fmt::Formatter<'_>, port: NonZeroU16) -> fmt::Result {
    if port == HTTPS_PORT {
        return Ok(());
    }

    write!(formatter, ":{port}")
}

// The hosts that a launch may reach, or all public ones, and the secrets that
// it has at some.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressAllowed"))]
#[serde(default, deny_unknown_fields)]
pub struct Allowed {
    #[serde(skip_serializing_if = "is_default")]
    pub public: bool,

    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub hosts: BTreeSet<AllowedHost>,

    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub secrets: BTreeSet<SecretHost>,
}

impl Allowed {
    pub fn is_empty(&self) -> bool {
        self.hosts.is_empty() && self.secrets.is_empty()
    }

    // The variables that get a placeholder.
    pub fn variables(&self) -> impl Iterator<Item = &str> {
        self.secrets
            .iter()
            .filter_map(|secret| secret.variable.as_deref())
    }
}

impl Validate for Allowed {
    fn validate(&self) -> Result<()> {
        if self.is_empty() {
            return Err(Error::invalid(
                "allowed egress names at least one host or secret",
            ));
        }

        if self.public && !self.hosts.is_empty() {
            return Err(Error::invalid(
                "allowed egress names either hosts or `public`, which has all of them",
            ));
        }

        if self.hosts.len() > MAX_HOSTS {
            return Err(Error::invalid(format!(
                "a launch allows at most {MAX_HOSTS} hosts"
            )));
        }

        if self.secrets.len() > MAX_SECRETS {
            return Err(Error::invalid(format!(
                "a launch has secrets at no more than {MAX_SECRETS} hosts"
            )));
        }

        let variables: Vec<_> = self.variables().collect();
        if variables.iter().collect::<BTreeSet<_>>().len() != variables.len() {
            return Err(Error::invalid(
                "two secrets at hosts name the same variable",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_secrets_at_hosts_read_a_port_a_form_and_a_variable() -> Result {
        for (text, port, form) in [
            ("key@api.example.com", 443, "bearer"),
            ("key@api.example.com:8443", 8443, "bearer"),
            ("KEY=key@api.example.com:x-api-key", 443, "x-api-key"),
            ("key@git.example.com:8443:basic", 8443, "basic"),
            ("key@git.example.com:basic/oauth2", 443, "basic/oauth2"),
        ] {
            let secret: SecretHost = text.parse()?;
            assert_eq!(
                (secret.port.get(), secret.form.to_string()),
                (port, form.to_owned())
            );
            assert_eq!(secret.to_string(), text);
        }

        for text in [
            "api.example.com",
            "key@*.example.com",
            "key@api.example.com:host",
            "key@api.example.com:x-api-key:8443",
            "=key@api.example.com",
        ] {
            assert!(text.parse::<SecretHost>().is_err(), "{text}");
        }
        Ok(())
    }
}
