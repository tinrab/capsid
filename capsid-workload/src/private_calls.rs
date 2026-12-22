use std::time::Instant;

use capsid_authority::REPORT_TTL;
use capsid_model::Instance;
use capsid_store::ControllerStore;

// Whether no private call or request of an edge is open to an instance that has
// lost its routes, and none can come. Its worker says so only once it knows that
// they are gone.
pub(crate) fn finished(store: &ControllerStore, instance: &Instance) -> bool {
    let provides = instance
        .spec
        .private_network
        .as_ref()
        .is_some_and(|attachment| !attachment.provide.is_empty())
        || !instance.spec.exposed_ports.is_empty();
    !provides
        || store
            .commits()
            .loads()
            .calls(instance.worker, Instant::now())
            .is_some_and(|(calls, age)| {
                age < REPORT_TTL && !calls.active.contains_key(&instance.attempt)
            })
}
