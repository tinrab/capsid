// The JSON Schema of a type that serializes as a string, for the types that
// the macros here declare; it is empty without the `schema` feature, which
// writes the API's schema. IDs keep their names; other strings are written in
// place, since several modules have a `Name` or a `Kind` of their own.
#[cfg(feature = "schema")]
#[macro_export]
#[doc(hidden)]
macro_rules! schema_string {
    ($name:ident) => {
        impl $crate::schemars::JsonSchema for $name {
            fn inline_schema() -> bool {
                true
            }

            fn schema_name() -> ::std::borrow::Cow<'static, str> {
                ::core::stringify!($name).into()
            }

            fn json_schema(
                _: &mut $crate::schemars::SchemaGenerator,
            ) -> $crate::schemars::Schema {
                $crate::schemars::json_schema!({"type": "string"})
            }
        }
    };
    ($name:ident, $format:literal) => {
        impl $crate::schemars::JsonSchema for $name {
            fn schema_name() -> ::std::borrow::Cow<'static, str> {
                ::core::stringify!($name).into()
            }

            fn json_schema(
                _: &mut $crate::schemars::SchemaGenerator,
            ) -> $crate::schemars::Schema {
                $crate::schemars::json_schema!({"type": "string", "format": $format})
            }
        }
    };
}

#[cfg(not(feature = "schema"))]
#[macro_export]
#[doc(hidden)]
macro_rules! schema_string {
    ($name:ident $(, $format:literal)?) => {};
}
