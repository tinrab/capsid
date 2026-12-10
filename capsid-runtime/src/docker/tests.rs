use std::path::Path;

use bollard::models::MountType;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{AttemptId, InstanceId, InstanceSpec, Resources, Runtime, RuntimeMode};
use capsid_protocol::boot::Network;

use super::{Docker, HOLDER_LABEL, INSTANCE_LABEL, ROOT_LABEL, distinct_gpus, holder_spec, spec};
use crate::{
    DiskSource, LaunchSpec, Purpose, RuntimeConfig,
    testing::{self, valid_name},
};

fn instance_spec() -> InstanceSpec {
    InstanceSpec {
        image_mib: 0,
        lifetime_ms: None,
        runtime: Runtime::Docker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        script_host: false,
        events: Default::default(),
        functions: Default::default(),
        name: valid_name("web"),
        image: testing::image_id('0'),
        argv: vec!["/bin/server".to_owned(), "/host/secret".to_owned()],
        environment: [("HOST_PATH".to_owned(), "/etc/shadow".to_owned())].into(),
        process: Default::default(),
        resources: Resources {
            vcpus: 2,
            memory_mib: 256,
            writable_mib: 64,
            gpus: 0,
            shm_mib: None,
        },
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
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
        mode: RuntimeMode::DiagnosticUnjailed,
        spec,
        runtime,
        purpose,
        network: Network::Isolated,
        disk: DiskSource::Empty,
    }
}

#[test]
fn test_containers_run_the_agent_without_a_network_and_with_only_host_selected_mounts() -> Result {
    let docker = Docker {
        socket: "/run/docker.sock".into(),
        agent: "/assets/capsid-agent".into(),
        gpus: Vec::new(),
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
    assert_eq!(body.entrypoint, Some(vec!["/.capsid/agent".to_owned()]));
    assert_eq!(body.cmd, Some(Vec::new()));
    assert_eq!(body.user.as_deref(), Some("0:0"));
    assert_eq!(body.env, Some(Vec::new()));
    let labels = body.labels.ok_or("missing labels")?;
    assert_eq!(
        labels.get(INSTANCE_LABEL),
        Some(&config.instance.to_string())
    );
    assert_eq!(labels.get(ROOT_LABEL).map(String::as_str), Some("/state"));
    let host = body.host_config.ok_or("missing host configuration")?;
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    assert_eq!(host.nano_cpus, Some(2_000_000_000));
    assert_eq!(host.memory, Some(256 * 1024 * 1024));
    assert_eq!(host.memory_swap, host.memory);
    assert_eq!(host.init, Some(false));
    assert_eq!(host.runtime.as_deref(), Some("runc"));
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
fn test_networked_containers_join_a_runc_holder_that_has_no_capabilities() -> Result {
    let docker = Docker {
        socket: "/run/docker.sock".into(),
        agent: "/assets/capsid-agent".into(),
        gpus: Vec::new(),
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
        assert_eq!(host.runtime.as_deref(), Some("runc"));

        let body = holder_spec(state, &config, &docker, "sha256:abc")?;
        assert_eq!(body.cmd, Some(vec!["hold".to_owned()]));
        let labels = body.labels.ok_or("missing labels")?;
        assert_eq!(labels.get(HOLDER_LABEL), Some(&config.instance.to_string()));
        assert_eq!(labels.get(INSTANCE_LABEL), None);
        let host = body.host_config.ok_or("missing host configuration")?;
        assert_eq!(host.network_mode.as_deref(), Some("none"));
        assert_eq!(host.dns, Some(vec!["172.30.0.1".to_owned()]));
        assert_eq!(host.runtime.as_deref(), Some("runc"));
        assert_eq!(host.cap_drop, Some(vec!["ALL".to_owned()]));
        assert_eq!(host.readonly_rootfs, Some(true));
    }
    Ok(())
}

#[test]
fn test_a_gpu_that_cdi_names_twice_counts_once() {
    let gpus = |names: &[&str]| distinct_gpus(names.iter().map(|name| (*name).to_owned()));
    assert_eq!(
        gpus(&[
            "nvidia.com/gpu=all",
            "nvidia.com/gpu=GPU-one",
            "nvidia.com/gpu=0",
            "nvidia.com/gpu=1",
            "nvidia.com/gpu=GPU-two",
            "vendor.example/nic=0",
        ]),
        ["nvidia.com/gpu=0", "nvidia.com/gpu=1"]
    );
    assert_eq!(
        gpus(&["nvidia.com/gpu=GPU-one", "nvidia.com/gpu=all"]),
        ["nvidia.com/gpu=GPU-one"]
    );
}
