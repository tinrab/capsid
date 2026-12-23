// Implements serde for types that a document holds as their `Display` text and
// reads back through `FromStr`, with the schema of a string.
#[macro_export]
macro_rules! text_serde {
    ($($name:ident),+ $(,)?) => {$(
        $crate::schema_string!($name);

        impl ::serde::Serialize for $name {
            fn serialize<S: ::serde::Serializer>(
                &self,
                serializer: S,
            ) -> ::core::result::Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $name {
            fn deserialize<D: ::serde::Deserializer<'de>>(
                deserializer: D,
            ) -> ::core::result::Result<Self, D::Error> {
                <::std::string::String as ::serde::Deserialize>::deserialize(deserializer)?
                    .parse()
                    .map_err(<D::Error as ::serde::de::Error>::custom)
            }
        }
    )+};
}

#[cfg(test)]
mod tests {
    use std::{fmt, num::ParseIntError, str::FromStr};

    use crate::testing::Result;

    #[derive(Debug, PartialEq, Eq)]
    struct Port(u16);

    crate::text_serde!(Port);

    impl fmt::Display for Port {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "port {}", self.0)
        }
    }

    impl FromStr for Port {
        type Err = ParseIntError;

        fn from_str(text: &str) -> Result<Self, ParseIntError> {
            text.trim_start_matches("port ").parse().map(Self)
        }
    }

    #[test]
    fn test_a_text_type_serializes_as_its_text_and_parses_it_back() -> Result {
        let text = serde_json::to_string(&Port(80))?;
        assert_eq!(text, "\"port 80\"");
        assert_eq!(serde_json::from_str::<Port>(&text)?, Port(80));
        assert!(serde_json::from_str::<Port>("\"port x\"").is_err());
        Ok(())
    }
}
