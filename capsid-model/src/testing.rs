use crate::Name;

pub(crate) fn valid_name(value: impl Into<String>) -> Name {
    let value = value.into();
    Name::create(value.clone()).unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
}
