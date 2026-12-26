use std::path::Path;

use bollard::models::MountType;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{AttemptId, InstanceId, InstanceSpec, Resources, Runtime, RuntimeMode};
use capsid_protocol::boot::Network;

use super::{Docker, holder_spec, spec};
use crate::{
    DiskSource, LaunchSpec, Purpose, RuntimeConfig,
    testing::{self, valid_name},
};

fn instance_spec() -> InstanceSpec {
    InstanceSpec {
        name: valid_name("web"),
        runtime: Runtime::Docker,
        argv: vec!["/bin/server".to_owned(), "/host/secret".to_owned()],
        environment: [("HOST_PATH".to_owned(), "/etc/shadow".to_owned())].into(),
        resources: Resources {
            vcpus: 2,
            memory_mib: 256,
            writable_mib: 64,
            gpu: None,
            memory_reserve_mib: None,
            shm_mib: None,
        },
        ..testing::instance_spec()
    }
}

fn launch<'a>(
    spec: &'a InstanceSpec,
    runtime: &'a RuntimeConfig,
    purpose: &'a Purpose,
) -> LaunchSpec<'a> {
    LaunchSpec {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        mode: RuntimeMode::Confined,
        spec,
        runtime,
        purpose,
        network: Network::Isolated,
        disk: DiskSource::Empty,
        gpus: None,
    }
}

#[test]
fn test_containers_run_the_agent_without_a_network_and_with_only_host_selected_mounts() -> Result {
    let docker = Docker {
        socket: "/run/docker.sock".into(),
        agent: "/assets/capsid-agent".into(),
    };
    let instance = instance_spec();
    let runtime = RuntimeConfig::Docker(docker.clone());
    let purpose = Purpose::Application;
    let config = launch(&instance, &runtime, &purpose);
    let body = spec(
        &StateRoot::new("/state"),
        &config,
        &docker,
        "sha256:abc",
        Path::new("/state/channel"),
    )?;
    let host = body.host_config.ok_or("missing host configuration")?;
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    let mounts = host.mounts.ok_or("missing mounts")?;
    let sources: Vec<_> = mounts
        .iter()
        .map(|mount| {
            (
                mount.typ,
                mount.source.clone(),
                mount.target.clone().unwrap_or_default(),
                mount.read_only == Some(true),
            )
        })
        .collect();
    assert_eq!(
        sources,
        [
            (
                Some(MountType::BIND),
                Some("/assets/capsid-agent".into()),
                "/.capsid/agent".into(),
                true
            ),
            (
                Some(MountType::BIND),
                Some("/state/channel".into()),
                "/.capsid/channel".into(),
                false
            ),
            (Some(MountType::VOLUME), None, "/.capsid/data".into(), false),
        ]
    );
    Ok(())
}

#[test]
fn test_networked_containers_join_a_holder_that_has_no_capabilities() -> Result {
    let docker = Docker {
        socket: "/run/docker.sock".into(),
        agent: "/assets/capsid-agent".into(),
    };
    let instance = instance_spec();
    let runtime = RuntimeConfig::Docker(docker.clone());
    let purpose = Purpose::Application;
    for network in [Network::Egress, Network::Private] {
        let mut config = launch(&instance, &runtime, &purpose);
        config.network = network;
        let state = &StateRoot::new("/state");
        let body = spec(
            state,
            &config,
            &docker,
            "sha256:abc",
            Path::new("/state/channel"),
        )?;
        let holder = format!("capsid-{}-net", config.instance);
        let host = body.host_config.ok_or("missing host configuration")?;
        assert_eq!(host.network_mode, Some(format!("container:{holder}")));

        let body = holder_spec(state, &config, &docker, "sha256:abc")?;
        let host = body.host_config.ok_or("missing host configuration")?;
        assert_eq!(host.cap_drop, Some(vec!["ALL".to_owned()]));
        assert_eq!(host.readonly_rootfs, Some(true));
    }
    Ok(())
}
