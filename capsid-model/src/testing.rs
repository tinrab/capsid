use std::collections::{BTreeMap, BTreeSet};

use capsid_protocol::ContentDigest;

use crate::{
    Name, Runtime,
    gpu::{Gpu, Kind, State, Vendor},
};

pub fn valid_name(value: impl Into<String>) -> Name {
    let value = value.into();
    Name::create(value.clone()).unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
}

// A well-formed prepared image identity made of one repeated hex digit.
pub fn image_id(digit: char) -> ContentDigest {
    ContentDigest::from_hex(&digit.to_string().repeat(64))
        .unwrap_or_else(|error| panic!("invalid test image digit {digit}: {error}"))
}

// A healthy GPU with 80 GB that containers and sandboxes can use.
pub fn gpu(uuid: &str, kind: &str) -> Gpu {
    Gpu {
        uuid: uuid.to_owned(),
        vendor: Vendor::Nvidia,
        product: kind.to_owned(),
        kind: Kind::create(kind)
            .unwrap_or_else(|error| panic!("invalid test GPU kind {kind}: {error}")),
        memory_mib: 81_920,
        driver: "580.196.11".to_owned(),
        state: State::Ready,
        runtimes: BTreeSet::from([Runtime::Gvisor, Runtime::Docker]),
        holder: None,
        used: None,
        refusals: BTreeMap::new(),
    }
}
