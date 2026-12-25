use std::{error, fmt};

use crate::error::{Categorized, Category};

// A name that no variant of a `named_enum!` enum carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownName {
    what: &'static str,

    name: String,

    expected: &'static [&'static str],
}

impl UnknownName {
    pub fn new(what: &'static str, name: &str, expected: &'static [&'static str]) -> Self {
        Self {
            what,
            name: name.to_owned(),
            expected,
        }
    }
}

impl fmt::Display for UnknownName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "unknown ")?;
        // `RestartPolicy` reads as "restart policy".
        for (index, character) in self.what.chars().enumerate() {
            if character.is_uppercase() && index > 0 {
                formatter.write_str(" ")?;
            }

            write!(formatter, "{}", character.to_lowercase())?;
        }
        write!(
            formatter,
            " {:?}; expected {}",
            self.name,
            self.expected.join(", ")
        )
    }
}

impl error::Error for UnknownName {}

impl Categorized for UnknownName {
    fn category(&self) -> Category {
        Category::InvalidInput
    }
}

// Declares an enum whose serde names, `as_str`, `FromStr`, and `Display` come
// from one table, so the wire names and the text cannot drift apart.
//
// The closed form lists every name: the enum must derive `Clone`, `Copy`,
// `Serialize`, and `Deserialize`, and gains `ALL` and `from_name`.
//
// The open form ends with `_ => Other(String)`, which keeps any other name that
// `check` accepts, and is followed by `check = path; error = Type;`, where
// `check` is a `fn(&str) -> Result<(), Type>`. Its serde impls are written
// here, so it derives neither serde trait, and it gains `AsRef<str>`.
#[macro_export]
macro_rules! named_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[$variant_meta:meta])*
                $variant:ident = $text:literal
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $(
                $(#[$variant_meta])*
                #[serde(rename = $text)]
                $variant,
            )+
        }

        impl $name {
            $vis const ALL: &'static [Self] = &[$(Self::$variant),+];

            $vis fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text,)+
                }
            }

            $vis fn from_name(name: &str) -> ::core::option::Option<Self> {
                match name {
                    $($text => ::core::option::Option::Some(Self::$variant),)+
                    _ => ::core::option::Option::None,
                }
            }
        }

        impl ::core::fmt::Display for $name {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl ::core::str::FromStr for $name {
            type Err = $crate::UnknownName;

            fn from_str(name: &str) -> ::core::result::Result<Self, $crate::UnknownName> {
                Self::from_name(name).ok_or_else(|| {
                    $crate::UnknownName::new(::core::stringify!($name), name, &[$($text),+])
                })
            }
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[$variant_meta:meta])*
                $variant:ident = $text:literal,
            )+
            _ => $other:ident(String) $(,)?
        }
        check = $check:path;
        error = $error:ty;
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $(
                $(#[$variant_meta])*
                $variant,
            )+
            $other(::std::string::String),
        }

        $crate::schema_string!($name);

        impl $name {
            $vis fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $text,)+
                    Self::$other(name) => name,
                }
            }
        }

        impl ::core::fmt::Display for $name {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl ::core::convert::AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl ::core::str::FromStr for $name {
            type Err = $error;

            fn from_str(name: &str) -> ::core::result::Result<Self, $error> {
                $check(name)?;
                Ok(match name {
                    $($text => Self::$variant,)+
                    _ => Self::$other(name.to_owned()),
                })
            }
        }

        impl ::serde::Serialize for $name {
            fn serialize<S: ::serde::Serializer>(
                &self,
                serializer: S,
            ) -> ::core::result::Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $name {
            fn deserialize<D: ::serde::Deserializer<'de>>(
                deserializer: D,
            ) -> ::core::result::Result<Self, D::Error> {
                let name = <::std::string::String as ::serde::Deserialize>::deserialize(deserializer)?;
                name.parse().map_err(<D::Error as ::serde::de::Error>::custom)
            }
        }
    };
}
