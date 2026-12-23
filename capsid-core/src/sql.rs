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

#[cfg(all(test, feature = "sql"))]
mod tests {
    use std::result;

    use rusqlite::{Connection, Error};
    use serde::{Deserialize, Serialize};

    use crate::testing::Result;

    crate::named_enum! {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        enum Phase {
            Pending = "pending",
            Running = "running",
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
    #[error("empty label")]
    struct EmptyLabel;

    crate::string_newtype! {
        #[derive(Debug, Clone, PartialEq, Eq)]
        struct Label(String);
        error = EmptyLabel;
    }

    impl Label {
        fn create(value: String) -> result::Result<Self, EmptyLabel> {
            if value.is_empty() {
                return Err(EmptyLabel);
            }
            Ok(Self(value))
        }
    }

    crate::sql_text!(Phase, Label);

    fn connection() -> Result<Connection> {
        let connection = Connection::open_in_memory()?;
        connection.execute("CREATE TABLE rows (phase TEXT, label TEXT)", ())?;
        Ok(connection)
    }

    #[test]
    fn test_sql_text_stores_the_text_and_reads_it_back() -> Result {
        let connection = connection()?;
        let label: Label = "web".parse()?;
        for phase in Phase::ALL {
            connection.execute("INSERT INTO rows VALUES (?1, ?2)", (phase, &label))?;
        }
        let mut statement = connection.prepare("SELECT phase, label FROM rows ORDER BY rowid")?;
        let stored = statement
            .query_map((), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            stored,
            [
                ("pending".to_owned(), label.as_str().to_owned()),
                ("running".to_owned(), "web".to_owned())
            ]
        );
        let read = statement
            .query_map((), |row| {
                Ok((row.get::<_, Phase>(0)?, row.get::<_, Label>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            read,
            [(Phase::Pending, label.clone()), (Phase::Running, label)]
        );
        Ok(())
    }

    #[test]
    fn test_sql_text_rejects_a_column_that_does_not_parse() -> Result {
        let connection = connection()?;
        connection.execute("INSERT INTO rows VALUES ('stopped', '')", ())?;
        let phase =
            connection.query_row("SELECT phase FROM rows", (), |row| row.get::<_, Phase>(0));
        assert!(matches!(phase, Err(Error::FromSqlConversionFailure(..))));
        let label =
            connection.query_row("SELECT label FROM rows", (), |row| row.get::<_, Label>(0));
        assert!(matches!(label, Err(Error::FromSqlConversionFailure(..))));
        Ok(())
    }
}
