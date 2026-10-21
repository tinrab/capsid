//! Shared recursive validation; host and execution policy belong to callers.
#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
use crate::{Extensions, ValidationKind};
use crate::{Validate, ValidationError};
use std::collections::BTreeMap;

#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
pub(crate) fn invalid(message: &'static str) -> ValidationError {
    ValidationError::new(ValidationKind::Invalid, message)
}
#[cfg(any(feature = "runtime", feature = "distribution"))]
pub(crate) fn missing(message: &'static str) -> ValidationError {
    ValidationError::new(ValidationKind::Missing, message)
}
#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
pub(crate) fn conflict(message: &'static str) -> ValidationError {
    ValidationError::new(ValidationKind::Conflict, message)
}
#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
pub(crate) fn identifier(value: &str) -> Result<(), ValidationError> {
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(invalid(
            "expected a nonempty identifier without control characters",
        ));
    }
    Ok(())
}
#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
pub(crate) fn extensions(value: &Extensions, known: &[&str]) -> Result<(), ValidationError> {
    for name in value.keys() {
        if known.contains(&name.as_str()) {
            return Err(conflict("extension shadows a known field").at(name));
        }
    }
    Ok(())
}
#[cfg(feature = "runtime")]
pub(crate) fn version(value: &str) -> Result<(), ValidationError> {
    semver::Version::parse(value).map_err(|_| {
        ValidationError::new(
            ValidationKind::Version,
            "expected a semantic specification version",
        )
    })?;
    Ok(())
}
#[cfg(feature = "image")]
pub(crate) fn timestamp(value: &str) -> Result<(), ValidationError> {
    time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map_err(|_| invalid("expected an RFC 3339 timestamp"))?;
    Ok(())
}

impl<T: Validate> Validate for Option<T> {
    fn validate(&self) -> Result<(), ValidationError> {
        if let Some(value) = self {
            value.validate()?;
        }
        Ok(())
    }
}
impl<T: Validate> Validate for Vec<T> {
    fn validate(&self) -> Result<(), ValidationError> {
        for (index, value) in self.iter().enumerate() {
            value.validate().map_err(|e| e.at(index.to_string()))?;
        }
        Ok(())
    }
}
impl<T: Validate> Validate for BTreeMap<String, T> {
    fn validate(&self) -> Result<(), ValidationError> {
        for (name, value) in self {
            value.validate().map_err(|e| e.at(name))?;
        }
        Ok(())
    }
}
macro_rules! scalar {
    ($($typ:ty),*) => { $(impl Validate for $typ { fn validate(&self) -> Result<(), ValidationError> { Ok(()) } })* };
}
scalar!(String, bool, u8, u16, u32, u64, i32, i64, serde_json::Value);
