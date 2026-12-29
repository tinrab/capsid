// Declares UUID identifier newtypes with `new`, `from_uuid`, `as_uuid`,
// `Display`, `FromStr`, serde as the UUID text, and the column conversions of
// `sql_text!`.
#[macro_export]
macro_rules! uuid_id {
    ($($name:ident),+ $(,)?) => {$(
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            ::serde::Serialize,
            ::serde::Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name($crate::uuid::Uuid);

        $crate::schema_string!($name, "uuid");

        $crate::sql_text!($name);

        impl $name {
            #[expect(
                clippy::new_without_default,
                reason = "a default would be a fresh random ID, which reads like a neutral value"
            )]
            pub fn new() -> Self {
                Self($crate::uuid::Uuid::new_v4())
            }

            pub fn from_uuid(uuid: $crate::uuid::Uuid) -> Self {
                Self(uuid)
            }

            pub fn as_uuid(&self) -> $crate::uuid::Uuid {
                self.0
            }
        }

        impl ::core::fmt::Display for $name {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                self.0.fmt(formatter)
            }
        }

        impl ::core::str::FromStr for $name {
            type Err = $crate::uuid::Error;

            fn from_str(input: &str) -> ::core::result::Result<Self, Self::Err> {
                $crate::uuid::Uuid::parse_str(input).map(Self)
            }
        }
    )+};
}
