use std::{error, fmt};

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

// Declares a fieldless enum whose serde names, `as_str`, `ALL`, `FromStr`, and
// `Display` come from one table, so the wire names and the text cannot drift
// apart. The enum must derive `Clone`, `Copy`, `Serialize`, and `Deserialize`.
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
    }
}
