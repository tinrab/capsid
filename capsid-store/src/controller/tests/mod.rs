mod authority;
mod volumes;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Launch, NamedCreation, NodeId, ObservedState, OperationKind, PreparationId, RequestId, RunSpec,
    VolumeMount, VolumeMountRequest,
    run::RunSource,
    volume::{self},
};

use crate::{
    controller::{volumes::validate_placed_mounts, *},
    testing::{self, spec, valid_name},
};

fn named(name: &str) -> Result<NamedCreation> {
    Ok(NamedCreation {
        run: RunSpec {
            name: valid_name(name),
            auto_remove: false,
            sleep_after_ms: None,
            sleep_standby: false,
            launch: Launch::new("local-name".to_owned()),
        },
        manifest: capsid_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}
