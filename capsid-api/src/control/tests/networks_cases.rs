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

#[test]
fn test_another_projects_private_networks_read_as_missing() -> Result {
    check(cases)
}

#[test]
fn test_a_deploy_replaces_the_name_of_its_private_network_with_the_id() -> Result {
    let mut world = World::create()?;
    let network = world.network.clone();
    let spec = |network: String| -> Result<workload::Spec> {
        Ok(serde_json::from_value(json!({
            "name": "named", "kind": "service", "image": "python", "replicas": 0,
            "private_network": {"network": network, "allow": ["db:5432"]},
        }))?)
    };
    let request_id = RequestId::new();
    let deploy = |world: &mut World, network: String| -> Result<_> {
        Ok(dispatch(
            workloads::Deploy {
                request: DeployRequest {
                    request_id,
                    spec: spec(network)?,
                    expect: None,
                },
                owner: None,
            },
            &mut world.core,
        )?)
    };
    // Another project's network has no name here.
    world.core.store.set_scope(Scope::Project(world.b.id));
    assert!(deploy(&mut world, network.name.to_string()).is_err());

    world.core.store.set_scope(Scope::Project(world.a.id));
    let deployed = deploy(&mut world, network.name.to_string())?;
    let launch = &deployed.revision.spec.launch;
    let attachment = launch.private_attachment()?.ok_or("no attachment")?;
    assert_eq!(attachment.network, network.id);
    // The name and the ID are the same deploy.
    for target in [network.name.to_string(), network.id.to_string()] {
        assert_eq!(
            deploy(&mut world, target)?.workload.id,
            deployed.workload.id
        );
    }

    let planned = dispatch(
        workloads::Plan {
            request: PlanRequest {
                spec: spec(network.name.to_string())?,
            },
        },
        &mut world.core,
    )?;
    assert_eq!(planned.action, Action::Unchanged);
    Ok(())
}
