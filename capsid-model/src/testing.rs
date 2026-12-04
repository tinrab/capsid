pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

pub(crate) fn valid_name(value: impl Into<String>) -> crate::Name {
    let value = value.into();
    crate::Name::create(value.clone())
        .unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
}
