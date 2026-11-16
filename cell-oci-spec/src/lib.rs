#![doc = include_str!("../README.md")]

mod digest;
mod error;
pub mod json;
pub(crate) mod validation;

pub use digest::{DescriptorSize, Digest, DigestAlgorithm, Sha256Digest};
pub use error::{Error, ValidationError, ValidationKind};

pub type Extensions = std::collections::BTreeMap<String, serde_json::Value>;

pub type EmptyObject = std::collections::BTreeMap<String, serde_json::Value>;

pub trait Validate {
    fn validate(&self) -> Result<(), ValidationError>;
}

#[cfg(any(feature = "runtime", feature = "distribution"))]
macro_rules! string_enum {
    (@check $value:expr;) => { crate::validation::identifier($value) };
    (@check $value:expr; $check:path) => { $check($value) };
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $wire:literal,)* } $(check = $check:path;)? ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub enum $name {
            $(#[doc = $wire] $variant,)*

            Other(String),
        }
        impl $name {

            pub fn as_str(&self) -> &str {
                match self { $(Self::$variant => $wire,)* Self::Other(value) => value }
            }
        }
        impl std::str::FromStr for $name {
            type Err = crate::ValidationError;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                crate::string_enum!(@check value; $($check)?)?;
                Ok(match value { $($wire => Self::$variant,)* _ => Self::Other(value.to_owned()) })
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str(self.as_str()) }
        }
        impl AsRef<str> for $name { fn as_ref(&self) -> &str { self.as_str() } }
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> { serializer.serialize_str(self.as_str()) }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = <String as serde::Deserialize>::deserialize(deserializer)?;
                value.parse().map_err(serde::de::Error::custom)
            }
        }
        impl crate::Validate for $name {
            fn validate(&self) -> Result<(), crate::ValidationError> { crate::string_enum!(@check self.as_str(); $($check)?) }
        }
    };
}

#[cfg(any(feature = "runtime", feature = "distribution"))]
pub(crate) use string_enum;

#[cfg(feature = "distribution")]
pub mod distribution;
#[cfg(feature = "image")]
pub mod image;
#[cfg(feature = "runtime")]
pub mod runtime;
