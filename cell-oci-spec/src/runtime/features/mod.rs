//! Declarative runtime feature reporting, not a host capability probe.
mod models;
use crate::{
    ValidationError,
    validation::{invalid, version},
};
pub use models::*;
fn validate_features(value: &Features) -> Result<(), ValidationError> {
    version(&value.oci_version_min).map_err(|e| e.at("ociVersionMin"))?;
    version(&value.oci_version_max).map_err(|e| e.at("ociVersionMax"))?;
    let min =
        semver::Version::parse(&value.oci_version_min).map_err(|_| invalid("invalid version"))?;
    let max =
        semver::Version::parse(&value.oci_version_max).map_err(|_| invalid("invalid version"))?;
    if min > max {
        return Err(invalid("minimum feature version exceeds maximum"));
    }
    Ok(())
}
