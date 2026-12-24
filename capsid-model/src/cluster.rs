use std::{
    collections::BTreeMap,
    fmt,
    net::{IpAddr, SocketAddr},
    num::NonZeroU64,
    str::FromStr,
};

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    AgentTag, ClusterId, NodeId,
    error::{Error, Result},
};

const MAX_LABELS: usize = 32;

const MAX_LABEL_KEY_BYTES: usize = 63;

const MAX_LABEL_VALUE_BYTES: usize = 127;

// A controller's epoch counts generations in its low bits, within the era in the
// high ones, which a restore and a rebuild begin. Every epoch of a new era is
// above any that a worker saw before.
pub const ERA_BITS: u32 = 32;

pub fn era(controller_epoch: NonZeroU64) -> u64 {
    controller_epoch.get() >> ERA_BITS
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Role {
        Worker = "worker",
        Proxy = "proxy",
        Controller = "controller",
    }
}

capsid_core::sql_text!(Role);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkerSession {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub agent: AgentTag,

    pub controller_epoch: NonZeroU64,
}

impl WorkerSession {
    pub fn era(&self) -> u64 {
        era(self.controller_epoch)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            .map_err(|error| Error::invalid("invalid cluster endpoint").with_source(error))?
            .try_into()
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

// How many of `replicas` have to agree for all of them to be bound.
pub fn majority(replicas: usize) -> usize {
    replicas / 2 + 1
}

// The label whose value says which workers are near each other.
pub const REGION_LABEL: &str = "region";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    pub fn under(&self, child: &Self) -> Self {
        let mut labels = child.0.clone();
        labels.extend(self.0.clone());
        Self(labels)
    }

    // These labels with `changes` made, where `None` removes one.
    pub fn changed(&self, changes: &BTreeMap<String, Option<String>>) -> Result<Self> {
        let mut labels = self.0.clone();
        for (key, value) in changes {
            match value {
                Some(value) => labels.insert(key.clone(), value.clone()),
                None => labels.remove(key),
            };
        }
        Self::try_from(labels)
    }

    // The changes that make these labels `wanted`.
    fn changes_to(&self, wanted: &Self) -> BTreeMap<String, Option<String>> {
        let gone = self.0.keys().filter(|key| wanted.get(key).is_none());
        gone.map(|key| (key.clone(), None))
            .chain(
                wanted
                    .iter()
                    .filter(|(key, value)| self.get(key) != Some(value))
                    .map(|(key, value)| (key.to_owned(), Some(value.to_owned()))),
            )
            .collect()
    }

    // The pairs both carry.
    pub(crate) fn intersection(&self, other: &Self) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(key, value)| other.get(key) == Some(value.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
    }

    pub fn contains(&self, required: &Self) -> bool {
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
            return Err(Error::invalid(format!(
                "labels are at most {MAX_LABELS} KEY=VALUE pairs, with keys of up to {MAX_LABEL_KEY_BYTES} letters, digits, or any of `._-/`, and values of 1 to {MAX_LABEL_VALUE_BYTES} bytes"
            )));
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

// How cluster administrators mark a node: placement rules name its labels, and
// only an instance that tolerates every one of its taints runs there.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Marks {
    #[serde(skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,

    #[serde(skip_serializing_if = "Labels::is_empty")]
    pub taints: Labels,
}

impl Marks {
    pub fn is_empty(&self) -> bool {
        self.labels.is_empty() && self.taints.is_empty()
    }

    pub fn changed(&self, request: &MarkRequest) -> Result<Self> {
        Ok(Self {
            labels: self.labels.changed(&request.labels)?,
            taints: self.taints.changed(&request.taints)?,
        })
    }
}

// Labels and taints to set on a node; `None` removes one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MarkRequest {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, Option<String>>,

    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub taints: BTreeMap<String, Option<String>>,
}

impl MarkRequest {
    // What makes a node's `current` marks the `wanted` ones, if they differ.
    pub fn between(current: &Marks, wanted: &Marks) -> Option<Self> {
        (current != wanted).then(|| Self {
            labels: current.labels.changes_to(&wanted.labels),
            taints: current.taints.changes_to(&wanted.taints),
        })
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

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

    #[test]
    fn test_marks_change_only_what_a_request_names() -> Result {
        let marks = |labels: &str, taints: &str| -> Result<Marks> {
            Ok(Marks {
                labels: labels.parse()?,
                taints: taints.parse()?,
            })
        };
        let current = marks("disk=ssd,zone=a", "pool=acme")?;
        let wanted = marks("rack=1,zone=b", "pool=acme")?;
        let request = MarkRequest::between(&current, &wanted).ok_or("they differ")?;
        assert_eq!(
            serde_json::to_value(&request)?,
            serde_json::json!({"labels": {"disk": null, "rack": "1", "zone": "b"}})
        );
        assert_eq!(current.changed(&request)?, wanted);
        assert_eq!(MarkRequest::between(&wanted, &wanted), None);
        Ok(())
    }
}
