// Declares a newtype over a `String` that is valid by construction, with
// `as_str`, `Display`, `AsRef<str>`, `FromStr`, `TryFrom<String>`,
// `From<T> for String`, and serde as the string. Every way in goes through the
// type's own `create`, which takes a `String` (or `impl Into<String>`) and
// returns `Result<Self, Type>` for the `error = Type;` that follows the struct,
// so a deserialized value is validated like a parsed one.
#[macro_export]
macro_rules! string_newtype {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident(String);
        error = $error:ty;
    ) => {
        $(#[$meta])*
        $vis struct $name(::std::string::String);

        $crate::schema_string!($name);

        impl $name {
            $vis fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl ::core::fmt::Display for $name {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl ::core::convert::AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl ::core::str::FromStr for $name {
            type Err = $error;

            fn from_str(value: &str) -> ::core::result::Result<Self, $error> {
                Self::create(::std::string::String::from(value))
            }
        }

        impl ::core::convert::TryFrom<::std::string::String> for $name {
            type Error = $error;

            fn try_from(value: ::std::string::String) -> ::core::result::Result<Self, $error> {
                Self::create(value)
            }
        }

        impl ::core::convert::From<$name> for ::std::string::String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl ::serde::Serialize for $name {
            fn serialize<S: ::serde::Serializer>(
                &self,
                serializer: S,
            ) -> ::core::result::Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $name {
            fn deserialize<D: ::serde::Deserializer<'de>>(
                deserializer: D,
            ) -> ::core::result::Result<Self, D::Error> {
                let value =
                    <::std::string::String as ::serde::Deserialize>::deserialize(deserializer)?;
                Self::create(value).map_err(<D::Error as ::serde::de::Error>::custom)
            }
        }
    };
}

#[cfg(test)]
mod tests {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
    #[error("labels are lowercase")]
    struct Uppercase;

    crate::string_newtype! {
        #[derive(Debug, Clone, PartialEq, Eq)]
        struct Label(String);
        error = Uppercase;
    }

    impl Label {
        fn create(value: impl Into<String>) -> Result<Self, Uppercase> {
            let value = value.into();
            if value.bytes().any(|byte| byte.is_ascii_uppercase()) {
                return Err(Uppercase);
            }
            Ok(Self(value))
        }
    }

    #[test]
    fn test_a_string_newtype_validates_every_way_in() {
        let label: Result<Label, _> = "web".parse();
        assert_eq!(label.as_ref().map(Label::as_str), Ok("web"));
        assert_eq!("Web".parse::<Label>(), Err(Uppercase));
        assert_eq!(Label::try_from("Web".to_owned()), Err(Uppercase));
        assert_eq!(
            Label::try_from("web".to_owned()).map(String::from),
            Ok("web".to_owned())
        );
        assert!(serde_json::from_str::<Label>("\"Web\"").is_err());
        assert_eq!(
            serde_json::from_str::<Label>("\"web\"")
                .ok()
                .map(|label| label.to_string()),
            Some("web".to_owned())
        );
    }

    #[test]
    fn test_a_string_newtype_serializes_as_its_string() {
        let label = Label::create("web").ok();
        assert_eq!(
            label
                .as_ref()
                .map(|label| serde_json::to_string(label).ok()),
            Some(Some("\"web\"".to_owned()))
        );
        assert_eq!(label.as_ref().map(AsRef::as_ref), Some("web"));
    }
}
