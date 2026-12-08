use capsid_model::Name;
use capsid_protocol::ContentDigest;

use crate::{Drivers, Firecracker};

pub type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

pub fn valid_name(value: impl Into<String>) -> Name {
    let value = value.into();
    Name::create(value.clone()).unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
}

// A well-formed prepared image identity made of one repeated hex digit.
pub fn image_id(digit: char) -> ContentDigest {
    ContentDigest::from_hex(&digit.to_string().repeat(64))
        .unwrap_or_else(|error| panic!("invalid test image digit {digit}: {error}"))
}

// Drivers that are never executed.
pub fn drivers() -> Drivers {
    Drivers {
        executable: "/unused/capsid".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
        host: None,
    }
}
