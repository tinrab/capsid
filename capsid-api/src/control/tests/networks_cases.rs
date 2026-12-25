use capsid_model::private_network::ShareRequest;

use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(
        &[route::NETWORKS],
        dispatch(networks::List, &mut world.core),
    )?;
    let network_target = || world.network.id.to_string();
    cases.hidden(
        &[route::NETWORK],
        dispatch(
            networks::Get {
                target: network_target(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::NETWORK_SHARE],
        dispatch(
            networks::Share {
                target: network_target(),
                request: ShareRequest {
                    service: "db".parse()?,
                    shared: true,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::NETWORK_REMOVE],
        dispatch(
            networks::Remove {
                target: network_target(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}
