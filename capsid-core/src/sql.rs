// Implements `ToSql` and `FromSql` for types that a column holds as their
// `Display` text and reads back through `FromStr`, such as `named_enum!` and
// `string_newtype!` types; it is empty without the `sql` feature.
#[cfg(feature = "sql")]
#[macro_export]
macro_rules! sql_text {
    ($($name:ty),+ $(,)?) => {$(
        impl $crate::rusqlite::ToSql for $name {
            fn to_sql(
                &self,
            ) -> $crate::rusqlite::Result<$crate::rusqlite::types::ToSqlOutput<'_>> {
                Ok($crate::rusqlite::types::ToSqlOutput::from(self.to_string()))
            }
        }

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

#[cfg(not(feature = "sql"))]
#[macro_export]
macro_rules! sql_text {
    ($($name:ty),+ $(,)?) => {};
}
