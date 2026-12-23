use std::{collections::BTreeSet, fmt, num::NonZeroU16, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    Name, NodeId, Validate,
    cluster::{Labels, valid_key},
    error::{Error, Result},
};

const MAX_PREFERENCES: usize = 8;

const MAX_AVOIDED: usize = 8;

const MAX_WEIGHT: u8 = 100;

// Where an instance may run and which workers it favors. The node, the labels,
// and the taints it tolerates decide whether a worker may take it at all; the
// preferences, the spread, and the rest only rank the workers that may.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Rules {
    // The one worker that may take it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefer: Vec<Preference>,

    // A label key, such as `zone`: a workload's replicas go to the value that
    // holds the fewest of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_per_worker: Option<NonZeroU16>,

    // Workloads of the same project whose replicas never share a worker with
    // this one's.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub avoid: BTreeSet<Name>,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub tolerate: Labels,
}

// A worker carrying every one of `labels` scores `weight`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Preference {
    pub labels: Labels,

    pub weight: u8,
}

impl Rules {
    pub fn on(node: NodeId) -> Self {
        Self {
            node: Some(node),
            ..Self::default()
        }
    }

    // The sum of the weights of the preferences `labels` satisfy.
    pub fn preference(&self, labels: &Labels) -> u32 {
        self.prefer
            .iter()
            .filter(|preference| labels.contains(&preference.labels))
            .map(|preference| u32::from(preference.weight))
            .sum()
    }

    // For `sandboxes` that placement doesn't count together.
    pub(crate) fn check_without_replicas(&self, sandboxes: &str) -> Result<()> {
        if self.spread.is_some() || self.max_per_worker.is_some() {
            return Err(Error::invalid(format!(
                "placement's spread and max_per_worker count the replicas of a workload or a pool; {sandboxes} take neither"
            )));
        }
        Ok(())
    }
}

impl Validate for Rules {
    fn validate(&self) -> Result<()> {
        if self.prefer.len() > MAX_PREFERENCES
            || self.prefer.iter().any(|preference| {
                preference.labels.is_empty() || !(1..=MAX_WEIGHT).contains(&preference.weight)
            })
        {
            return Err(Error::invalid(format!(
                "placement takes at most {MAX_PREFERENCES} preferences, each with labels and a weight of 1 to {MAX_WEIGHT}"
            )));
        }

        if self.spread.as_deref().is_some_and(|key| !valid_key(key)) {
            return Err(Error::invalid("placement spread names a label key"));
        }

        if self.avoid.len() > MAX_AVOIDED {
            return Err(Error::invalid(format!(
                "placement avoids at most {MAX_AVOIDED} workloads"
            )));
        }
        Ok(())
    }
}

// How readily an instance gives up its worker: an instance displaces only
// those of a lower priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "u8", into = "u8")]
pub struct Priority(u8);

impl Priority {
    pub(crate) const MAXIMUM: u8 = 100;

    const DEFAULT: u8 = 50;

    pub fn get(self) -> u8 {
        self.0
    }

    fn invalid() -> Error {
        Error::invalid(format!("a priority is between 0 and {}", Self::MAXIMUM))
    }
}

impl Default for Priority {
    fn default() -> Self {
        Self(Self::DEFAULT)
    }
}

impl TryFrom<u8> for Priority {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        if value > Self::MAXIMUM {
            return Err(Self::invalid());
        }
        Ok(Self(value))
    }
}

impl From<Priority> for u8 {
    fn from(priority: Priority) -> Self {
        priority.0
    }
}

impl fmt::Display for Priority {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for Priority {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        value
            .parse::<u8>()
            .map_err(|error| Self::invalid().with_source(error))?
            .try_into()
    }
}

// The taints a project's instances may tolerate: any they name, or only the
// ones listed, which they then tolerate without naming them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", tag = "kind", content = "taints")]
pub enum Tolerations {
    Any,

    Only(Labels),
}

impl Default for Tolerations {
    fn default() -> Self {
        Self::Only(Labels::default())
    }
}

// `any`, `none`, or the taints as `KEY=VALUE` pairs separated by commas.
impl FromStr for Tolerations {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "any" => Ok(Self::Any),
            "none" => Ok(Self::default()),
            taints => Ok(Self::Only(taints.parse()?)),
        }
    }
}

impl Tolerations {
    // The taints every instance of the project tolerates.
    pub fn granted(&self) -> Labels {
        match self {
            Self::Only(taints) => taints.clone(),
            Self::Any => Labels::default(),
        }
    }

    pub fn allows(&self, tolerate: &Labels) -> bool {
        match self {
            Self::Any => true,
            Self::Only(taints) => taints.contains(tolerate),
        }
    }

    // What both allow.
    pub fn narrow(&self, child: &Self) -> Self {
        match (self, child) {
            (Self::Any, other) | (other, Self::Any) => other.clone(),
            (Self::Only(parent), Self::Only(child)) => Self::Only(parent.intersection(child)),
        }
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_rules_rank_by_preference_and_validate_their_parts() -> Result {
        let rules: Rules = serde_json::from_value(serde_json::json!({
            "labels": {"pool": "compute"},
            "prefer": [{"labels": {"zone": "a"}, "weight": 30}, {"labels": {"disk": "ssd"}, "weight": 5}],
            "spread": "zone", "max_per_worker": 1, "avoid": ["cache"], "tolerate": {"gpu": "yes"}
        }))?;
        rules.validate()?;
        let worker: Labels = "zone=a,disk=ssd".parse()?;
        assert_eq!(rules.preference(&worker), 35);
        assert_eq!(rules.preference(&"zone=b".parse()?), 0);

        let mut invalid = rules.clone();
        invalid.prefer[0].weight = 0;
        assert!(invalid.validate().is_err());
        let mut invalid = rules;
        invalid.spread = Some("not a key".into());
        assert!(invalid.validate().is_err());
        assert!(serde_json::from_value::<Priority>(serde_json::json!(101)).is_err());
        Ok(())
    }

    #[test]
    fn test_tolerations_narrow_to_what_every_level_allows() -> Result {
        let pool = Tolerations::Only("pool=x,gpu=yes".parse()?);
        let child = Tolerations::Only("pool=x".parse()?);
        let none = Tolerations::default();
        assert_eq!(Tolerations::Any.narrow(&pool), pool);
        assert_eq!(pool.narrow(&child), child);
        assert_eq!(pool.narrow(&none), none);
        assert!(pool.allows(&"gpu=yes".parse()?));
        assert!(!child.allows(&"gpu=yes".parse()?));
        assert!(!none.allows(&"gpu=yes".parse()?));
        assert!(Tolerations::Any.allows(&"gpu=yes".parse()?));
        assert_eq!(child.granted(), "pool=x".parse()?);
        Ok(())
    }
}
