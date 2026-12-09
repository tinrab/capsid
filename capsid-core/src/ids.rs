// Declares UUID identifier newtypes with `new`, `from_uuid`, `as_uuid`,
// `Display`, `FromStr`, and serde as the UUID text; with the calling crate's
// `sql` feature, which must enable `capsid-core/sql`, also `ToSql` and
// `FromSql`.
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

        #[cfg(feature = "sql")]
        impl $crate::rusqlite::ToSql for $name {
            fn to_sql(
                &self,
            ) -> $crate::rusqlite::Result<$crate::rusqlite::types::ToSqlOutput<'_>> {
                Ok($crate::rusqlite::types::ToSqlOutput::from(self.to_string()))
            }
        }

        #[cfg(feature = "sql")]
        impl $crate::rusqlite::types::FromSql for $name {
            fn column_result(
                value: $crate::rusqlite::types::ValueRef<'_>,
            ) -> $crate::rusqlite::types::FromSqlResult<Self> {
                value.as_str()?.parse().map_err(|error| {
                    $crate::rusqlite::types::FromSqlError::Other(::std::boxed::Box::new(error))
                })
            }
        }
    )+};
}
