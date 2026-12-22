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

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    crate::named_enum! {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        enum RestartPolicy {
            Never = "never",
            OnFailure = "on_failure",
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
    #[error("empty name")]
    struct EmptyName;

    fn non_empty(name: &str) -> Result<(), EmptyName> {
        if name.is_empty() {
            return Err(EmptyName);
        }
        Ok(())
    }

    crate::named_enum! {
        #[derive(Debug, Clone, PartialEq, Eq)]
        enum Architecture {
            Amd64 = "amd64",
            Arm64 = "arm64",
            _ => Other(String),
        }
        check = non_empty;
        error = EmptyName;
    }

    #[test]
    fn test_a_named_enum_parses_prints_and_lists_its_names() {
        assert_eq!(RestartPolicy::ALL.len(), 2);
        assert_eq!("on_failure".parse(), Ok(RestartPolicy::OnFailure));
        assert_eq!(RestartPolicy::Never.to_string(), "never");
        assert_eq!(
            "always"
                .parse::<RestartPolicy>()
                .map_err(|error| error.to_string()),
            Err("unknown restart policy \"always\"; expected never, on_failure".to_owned())
        );
        assert_eq!(
            serde_json::to_string(&RestartPolicy::OnFailure).ok(),
            Some("\"on_failure\"".to_owned())
        );
        assert_eq!(
            serde_json::from_str::<RestartPolicy>("\"never\"").ok(),
            Some(RestartPolicy::Never)
        );
        assert!(serde_json::from_str::<RestartPolicy>("\"always\"").is_err());
        assert_eq!(
            RestartPolicy::from_name("never"),
            Some(RestartPolicy::Never)
        );
        assert_eq!(RestartPolicy::from_name("always"), None);
    }

    #[test]
    fn test_an_open_named_enum_keeps_unknown_names_that_pass_its_check() {
        assert_eq!("amd64".parse(), Ok(Architecture::Amd64));
        assert_eq!(
            "riscv64".parse(),
            Ok(Architecture::Other("riscv64".to_owned()))
        );
        assert_eq!(
            Architecture::Other("riscv64".to_owned()).as_str(),
            "riscv64"
        );
        assert_eq!(Architecture::Arm64.to_string(), "arm64");
        assert_eq!(Architecture::Arm64.as_ref(), "arm64");
        assert_eq!("".parse::<Architecture>(), Err(EmptyName));
        assert_eq!(
            serde_json::to_string(&Architecture::Other("s390x".to_owned())).ok(),
            Some("\"s390x\"".to_owned())
        );
        assert_eq!(
            serde_json::from_str::<Architecture>("\"arm64\"").ok(),
            Some(Architecture::Arm64)
        );
        assert_eq!(
            serde_json::from_str::<Architecture>("\"s390x\"").ok(),
            Some(Architecture::Other("s390x".to_owned()))
        );
        assert!(serde_json::from_str::<Architecture>("\"\"").is_err());
    }
}
