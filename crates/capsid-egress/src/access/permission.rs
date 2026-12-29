use std::{fmt, num::NonZeroU16};

use capsid_core::named_enum;
use capsid_model::egress::host::HostPattern;
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, SeqAccess, Visitor, value::SeqAccessDeserializer},
};

use crate::access::Destination;

const ANY: &str = "any";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestinationPattern {
    pub host: HostPattern,

    pub port: NonZeroU16,
}

impl From<Destination> for DestinationPattern {
    fn from(destination: Destination) -> Self {
        Self {
            host: destination.host.into(),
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
