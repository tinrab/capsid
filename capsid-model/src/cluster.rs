use std::{
    collections::BTreeMap,
    fmt,
    net::{IpAddr, SocketAddr},
    num::NonZeroU64,
    str::FromStr,
};

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    AgentTag, ClusterId, NodeId,
    error::{Error, Result},
};

pub const MAX_LABELS: usize = 32;

pub const MAX_LABEL_KEY_BYTES: usize = 63;

pub const MAX_LABEL_VALUE_BYTES: usize = 127;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    pub enum Role {
        Worker = "worker",
        Proxy = "proxy",
        Controller = "controller",
    }
}

impl FromStr for Role {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("role must be worker, proxy, or controller"))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for Role {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::from(self.as_str()))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for Role {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        value
            .as_str()?
            .parse()
            .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerSession {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub agent: AgentTag,

    pub controller_epoch: NonZeroU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SocketAddr", into = "SocketAddr")]
pub struct Endpoint(SocketAddr);

impl TryFrom<SocketAddr> for Endpoint {
    type Error = Error;

    fn try_from(value: SocketAddr) -> Result<Self> {
        let private = match value.ip() {
            IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
            IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
        };
        if !private || value.port() == 0 {
            return Err(Error::invalid(
                "cluster endpoint requires an explicit private or loopback IP and nonzero port",
            ));
        }
        Ok(Self(value))
    }
}

impl Endpoint {
    pub fn address(self) -> SocketAddr {
        self.0
    }
}

impl From<Endpoint> for SocketAddr {
    fn from(value: Endpoint) -> Self {
        value.0
    }
}

impl FromStr for Endpoint {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        value
            .parse::<SocketAddr>()
            .map_err(|_| Error::invalid("invalid cluster endpoint"))?
            .try_into()
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, String>",
    into = "BTreeMap<String, String>"
)]
pub struct Labels(BTreeMap<String, String>);

impl Labels {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    // These labels with `child`'s added, keeping these where both set a key.
    pub fn under(&self, child: &Labels) -> Labels {
        let mut labels = child.0.clone();
        labels.extend(self.0.clone());
        Labels(labels)
    }

    // The pairs both carry.
    pub fn intersection(&self, other: &Labels) -> Labels {
        Labels(
            self.0
                .iter()
                .filter(|(key, value)| other.get(key) == Some(value.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
    }

    pub fn contains(&self, required: &Labels) -> bool {
        required
            .iter()
            .all(|(key, value)| self.get(key) == Some(value))
    }
}

impl Labels {
    // Labels from `KEY=VALUE` pairs given one by one, such as repeated
    // command-line flags, where a repeated key is a mistake.
    pub fn from_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Result<Self> {
        let mut labels = BTreeMap::new();
        for (key, value) in pairs {
            if labels.contains_key(&key) {
                return Err(Error::invalid(format!("label {key} is given twice")));
            }

            labels.insert(key, value);
        }
        Self::try_from(labels)
    }
}

impl TryFrom<BTreeMap<String, String>> for Labels {
    type Error = Error;

    fn try_from(labels: BTreeMap<String, String>) -> Result<Self> {
        let invalid = labels.len() > MAX_LABELS
            || labels.iter().any(|(key, value)| {
                !valid_key(key)
                    || value.is_empty()
                    || value.len() > MAX_LABEL_VALUE_BYTES
                    || value.chars().any(char::is_control)
            });
        if invalid {
            return Err(Error::invalid(
                "labels require at most 32 nonempty KEY=VALUE pairs; keys use letters, digits, . _ - /",
            ));
        }
        Ok(Self(labels))
    }
}

pub(crate) fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_LABEL_KEY_BYTES
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-/".contains(&c))
}

// `KEY=VALUE` pairs separated by commas, as label selectors are written.
impl fmt::Display for Labels {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, (key, value)) in self.iter().enumerate() {
            if index > 0 {
                formatter.write_str(",")?;
            }

            write!(formatter, "{key}={value}")?;
        }
        Ok(())
    }
}

impl FromStr for Labels {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let mut labels = BTreeMap::new();
        for pair in value.split(',').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair
                .split_once('=')
                .ok_or_else(|| Error::invalid("labels are written KEY=VALUE[,KEY=VALUE]"))?;
            labels.insert(key.to_owned(), value.to_owned());
        }
        Self::try_from(labels)
    }
}

impl From<Labels> for BTreeMap<String, String> {
    fn from(labels: Labels) -> Self {
        labels.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    fn label(key: &str, value: &str) -> crate::Result<Labels> {
        Labels::try_from(BTreeMap::from([(key.to_owned(), value.to_owned())]))
    }

    #[test]
    fn test_labels_are_bounded_and_printable() {
        assert!(label("zone/a", "west-1").is_ok());
        assert!(label("", "west").is_err());
        assert!(label("zone", "").is_err());
        assert!(label("zone a", "west").is_err());
        assert!(label("zone", "we\nst").is_err());
        assert!(label(&"k".repeat(64), "west").is_err());
        let many: BTreeMap<String, String> = (0..33)
            .map(|index| (format!("key{index}"), "value".to_owned()))
            .collect();
        assert!(Labels::try_from(many).is_err());
    }

    #[test]
    fn test_roles_round_trip_through_their_names() -> Result {
        for role in [Role::Worker, Role::Proxy, Role::Controller] {
            assert_eq!(role.as_str().parse::<Role>()?, role);
        }
        assert!("observer".parse::<Role>().is_err());
        Ok(())
    }

    #[test]
    fn test_endpoints_require_a_private_address_and_port() {
        assert!("10.0.0.1:7000".parse::<Endpoint>().is_ok());
        assert!("127.0.0.1:7000".parse::<Endpoint>().is_ok());
        assert!("192.0.2.10:7000".parse::<Endpoint>().is_err());
        assert!("10.0.0.1:0".parse::<Endpoint>().is_err());
    }
}
