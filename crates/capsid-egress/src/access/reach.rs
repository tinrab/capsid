use std::{collections::BTreeSet, fmt};

use capsid_model::egress::AllowedHost;
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, SeqAccess, Visitor, value::SeqAccessDeserializer},
};

use crate::access::Destination;

const PUBLIC: &str = "public";

const ANY: &str = "any";

// In JSON the word `public` or `any`, or a list of hosts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reach {
    // Every public address, directly and without counting.
    Public,

    // Every host name at any port, through the gateway.
    Any,

    Only(BTreeSet<AllowedHost>),
}

impl Reach {
    pub(crate) fn covers(&self, destination: &Destination) -> bool {
        match self {
            Self::Public | Self::Any => true,
            Self::Only(hosts) => hosts.iter().any(|allowed| {
                allowed.port == destination.port && allowed.host.covers(&destination.host)
            }),
        }
    }

    pub(crate) fn includes(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Public, _) | (Self::Any, Self::Any | Self::Only(_)) => true,
            (Self::Only(own), Self::Only(other)) => other
                .iter()
                .all(|host| own.iter().any(|own| own.covers(host))),
            _ => false,
        }
    }

    // Its kind, which stays the same over the revisions of a policy.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Public => PUBLIC,
            Self::Any => ANY,
            Self::Only(_) => "a list of hosts",
        }
    }
}

impl Serialize for Reach {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Public => serializer.serialize_str(PUBLIC),
            Self::Any => serializer.serialize_str(ANY),
            Self::Only(hosts) => hosts.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Reach {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reader;

        impl<'de> Visitor<'de> for Reader {
            type Value = Reach;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, "{PUBLIC:?}, {ANY:?}, or a list of hosts")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Reach, E> {
                match value {
                    PUBLIC => Ok(Reach::Public),
                    ANY => Ok(Reach::Any),
                    _ => Err(E::invalid_value(de::Unexpected::Str(value), &self)),
                }
            }

            fn visit_seq<A: SeqAccess<'de>>(self, entries: A) -> Result<Reach, A::Error> {
                BTreeSet::deserialize(SeqAccessDeserializer::new(entries)).map(Reach::Only)
            }
        }

        deserializer.deserialize_any(Reader)
    }
}
