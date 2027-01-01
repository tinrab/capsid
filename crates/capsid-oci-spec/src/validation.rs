use std::collections::BTreeMap;

#[cfg(feature = "image")]
use time::format_description::well_known::Rfc3339;

#[cfg(feature = "image")]
use crate::Extensions;
use crate::{Validate, ValidationError};

#[cfg(feature = "image")]
pub(crate) fn identifier(value: &str) -> Result<(), ValidationError> {
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(ValidationError::invalid(
            "expected a nonempty identifier without control characters",
        ));
    }
    Ok(())
}

#[cfg(feature = "image")]
pub(crate) fn extensions(value: &Extensions, known: &[&str]) -> Result<(), ValidationError> {
    for name in value.keys() {
        if known.contains(&name.as_str()) {
            return Err(ValidationError::invalid("extension shadows a known field").at(name));
        }
    }
    Ok(())
}

#[cfg(feature = "image")]
pub(crate) fn timestamp(value: &str) -> Result<(), ValidationError> {
    // no-slop-allow: no-discarded-error -- the parser says only where it stopped, and the path names the field
    time::OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| ValidationError::invalid("expected an RFC 3339 timestamp"))?;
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
            value
                .validate()
                .map_err(|error| error.at(index.to_string()))?;
        }
        Ok(())
    }
}

impl<T: Validate> Validate for BTreeMap<String, T> {
    fn validate(&self) -> Result<(), ValidationError> {
        for (name, value) in self {
            value.validate().map_err(|error| error.at(name))?;
        }
        Ok(())
    }
}

// Values with no constraint of their own beyond their type.
macro_rules! scalar {
    ($($typ:ty),*) => {
        $(
            impl Validate for $typ {
                fn validate(&self) -> Result<(), ValidationError> {
                    Ok(())
                }
            }
        )*
    };
}

scalar!(String, bool, u8, u16, u32, u64, i32, i64, serde_json::Value);
