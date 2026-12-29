use std::{fmt, num::NonZeroU16};

use capsid_core::{named_enum, string_newtype};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, SeqAccess, Visitor, value::SeqAccessDeserializer},
};

use crate::{
    access::{Destination, Hostname},
    error::{Error, Result},
};

const ANY: &str = "any";

string_newtype! {
    // A host name, or `*.` and a name for every host below it.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct HostPattern(String);
    error = Error;
}

impl HostPattern {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        Ok(Self(match value.strip_prefix("*.") {
            Some(parent) => format!("*.{}", Hostname::create(parent)?),
            None => Hostname::create(value)?.into(),
        }))
    }

    fn covers(&self, host: &Hostname) -> bool {
        match self.0.strip_prefix('*') {
            Some(suffix) => host.as_str().ends_with(suffix),
            None => self.0 == host.as_str(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestinationPattern {
    pub host: HostPattern,

    pub port: NonZeroU16,
}

impl From<Destination> for DestinationPattern {
    fn from(destination: Destination) -> Self {
        Self {
            host: HostPattern(destination.host.into()),
            port: destination.port,
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum Operation {
        Http = "http",
        Connect = "connect",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Permission {
    pub destination: DestinationPattern,

    pub operation: Operation,
}

// In JSON the word `any`, or a list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Permissions {
    // Every host name, at any port.
    Any,

    Only(Vec<Permission>),
}

impl Permissions {
    pub(crate) fn cover(&self, destination: &Destination, operation: Operation) -> bool {
        match self {
            Self::Any => true,
            Self::Only(permissions) => permissions.iter().any(|permission| {
                permission.destination.host.covers(&destination.host)
                    && permission.destination.port == destination.port
                    && permission.operation == operation
            }),
        }
    }
}

impl Serialize for Permissions {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Any => serializer.serialize_str(ANY),
            Self::Only(permissions) => permissions.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Permissions {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reader;

        impl<'de> Visitor<'de> for Reader {
            type Value = Permissions;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, "{ANY:?} or a list of permissions")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Permissions, E> {
                if value == ANY {
                    Ok(Permissions::Any)
                } else {
                    Err(E::invalid_value(de::Unexpected::Str(value), &self))
                }
            }

            fn visit_seq<A: SeqAccess<'de>>(self, entries: A) -> Result<Permissions, A::Error> {
                Vec::deserialize(SeqAccessDeserializer::new(entries)).map(Permissions::Only)
            }
        }

        deserializer.deserialize_any(Reader)
    }
}
