mod authority;
mod volumes;

use capsid_database::{Resource, StoreError};
use capsid_host::StateLayout;
use capsid_model::{
    Launch, NamedCreation, NodeId, ObservedState, OperationKind, PreparationId, RequestId, RunSpec,
    Source, VolumeMount, VolumeMountRequest,
    run::RunSource,
    volume::{self, Volume},
};

use crate::{
    controller::{volumes::validate_placed_mounts, *},
    testing::{self, Result, spec, valid_name},
};

fn named(name: &str) -> Result<NamedCreation> {
    Ok(NamedCreation {
        run: RunSpec {
            name: valid_name(name),
            auto_remove: false,
            launch: Launch::new(Source::Image("local-name".to_owned())),
        },
        manifest: capsid_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}
