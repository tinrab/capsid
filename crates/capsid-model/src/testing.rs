use std::collections::{BTreeMap, BTreeSet};

use capsid_core::units::MIB;
use capsid_protocol::{ContentDigest, image::ImageDefaults};

use crate::{
    AttemptId, InstanceId, InstanceSpec, Name, Resources, RevisionId, Runtime,
    gpu::{Gpu, Kind, State, Vendor},
    image::{Image, Layer, ObjectSpec},
    publication::PublicationTarget,
    standby::Standby,
};

pub fn valid_name(value: impl Into<String>) -> Name {
    let value = value.into();
    Name::create(value.clone()).unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
}

// An image of two layers that has `image_id(digit)` as its ID. Images with the
// same `base` share their first layer.
pub fn image(digit: char, base: char) -> Image {
    let blob = |digest: ContentDigest| ObjectSpec { digest, bytes: MIB };
    let layer = |digest: ContentDigest| Layer {
        blob: blob(digest.clone()),
        diff_id: digest,
        expanded_bytes: 2 * MIB,
        files: 1,
    };
    let named = |part: &str| ContentDigest::of(format!("{part} {digit}").as_bytes());
    Image {
        manifest: blob(image_id(digit)),
        configuration: blob(named("configuration")),
        layers: vec![layer(image_id(base)), layer(named("layer"))],
        defaults: ImageDefaults {
            entrypoint: Vec::new(),
            command: vec!["/app/hello".to_owned()],
            environment: BTreeMap::new(),
            working_directory: "/".to_owned(),
            user: "0".to_owned(),
            stop_signal: "SIGTERM".to_owned(),
        },
    }
}

// A well-formed image ID made of one repeated hex digit.
pub fn image_id(digit: char) -> ContentDigest {
    ContentDigest::from_hex(&digit.to_string().repeat(64))
        .unwrap_or_else(|error| panic!("invalid test image digit {digit}: {error}"))
}

// A Firecracker sandbox that sets nothing beyond what every spec needs.
pub fn instance_spec() -> InstanceSpec {
    InstanceSpec {
        name: valid_name("sandbox"),
        image: image_id('0'),
        image_mib: 0,
        argv: vec!["/app/hello".to_owned()],
        environment: BTreeMap::new(),
        secrets: Default::default(),
        process: Default::default(),
        restart: Default::default(),
        auto_remove: false,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        workspaces: Vec::new(),
        mounts: Vec::new(),
        rebuild: None,
        bundles: Vec::new(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        screen: false,
        events: BTreeSet::new(),
        functions: BTreeSet::new(),
        durables: BTreeSet::new(),
        private_network: None,
        egress: Default::default(),
        ledgers: Vec::new(),
        buckets: Vec::new(),
        kms: Vec::new(),
        ca: Vec::new(),
        children: None,
        identity: Default::default(),
        resources: Resources::default(),
        runtime: Runtime::Firecracker,
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
        checkpoint: Default::default(),
        datasets: Vec::new(),
        tags: Default::default(),
    }
}

// An attempt of a replica that nothing else names.
pub fn publication_target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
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
