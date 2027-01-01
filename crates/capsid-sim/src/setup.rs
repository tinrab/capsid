// What a simulated cluster starts with, made through its own API.

use std::{collections::BTreeMap, fs, path::Path, time::Duration};

use capsid_artifact::ImageBlobs;
use capsid_authority::Authority;
use capsid_client::Client;
use capsid_core::{Category, files, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    api::route,
    bucket::{self, Bucket},
    image::{Image, Layer, ObjectSpec, version::Origin},
    ledger::{self, Ledger, Tail},
    private_network::{self, Network, NetworkSpec, ServicePort},
    time::UnixMillis,
    workload::{self, Inspection},
};
use capsid_protocol::{ContentDigest, image::ImageDefaults};
use capsid_store::{ControllerStore, VersionRequest};
use serde_json::json;
use tokio::time;

use crate::Options;

// The image of every sandbox here, which nothing starts.
const IMAGE: &str = "sim";

// The network of the service, if it has a port.
const NETWORK: &str = "sim";

const VOLUME: &str = "data";

// Nothing enforces it.
const VOLUME_MIB: u64 = 1_024;

const RETRY_INTERVAL: Duration = Duration::from_millis(20);

pub(crate) fn add_image(authority: &Authority, options: &Options) -> Result<()> {
    let staging = options.directory.join("image");
    files::private_directory(&staging)?;
    // The controllers only copy these, and nothing reads what is in them.
    let blob = |what: &str| -> Result<ObjectSpec> {
        let digest = ContentDigest::of(what.as_bytes());
        fs::write(staging.join(digest.hex()), what)?;
        Ok(ObjectSpec {
            digest,
            bytes: len_u64(what.len()),
        })
    };
    let layer = blob("layer")?;
    let image = Image {
        manifest: blob("manifest")?,
        configuration: blob("configuration")?,
        layers: vec![Layer {
            diff_id: layer.digest.clone(),
            expanded_bytes: layer.bytes,
            blob: layer,
            files: 1,
        }],
        defaults: ImageDefaults {
            entrypoint: Vec::new(),
            command: vec!["/program".to_owned()],
            environment: BTreeMap::new(),
            working_directory: "/".to_owned(),
            user: "0:0".to_owned(),
            stop_signal: "SIGTERM".to_owned(),
        },
    };
    ImageBlobs::of(&options.controller()).publish(&staging, &image)?;
    ControllerStore::open(authority)?.add_image_version(
        RequestId::new(),
        IMAGE,
        VersionRequest::Build,
        &image,
        Origin::Import,
        UnixMillis::now(),
    )?;
    Ok(())
}

// Makes the ledgers, the buckets, and the service that `options` ask for, and
// waits until all of it answers.
pub(crate) async fn deploy(api: &Path, options: &Options) -> Result<()> {
    let client = Client::new(api.to_owned());
    for name in &options.ledgers {
        let request = ledger::CreateRequest {
            request_id: RequestId::new(),
            spec: ledger::Spec::new(name.clone()),
        };
        while started(client.post::<_, Ledger>(route::LEDGERS, &request).await)?.is_none() {
            time::sleep(RETRY_INTERVAL).await;
        }
    }

    for name in &options.buckets {
        let request = bucket::CreateRequest {
            request_id: RequestId::new(),
            name: name.clone(),
        };
        while started(client.post::<_, Bucket>(route::BUCKETS, &request).await)?.is_none() {
            time::sleep(RETRY_INTERVAL).await;
        }
    }

    if let Some(service) = options.service()? {
        let request = private_network::CreateRequest {
            request_id: RequestId::new(),
            spec: network(options, service)?,
        };
        while started(client.post::<_, Network>(route::NETWORKS, &request).await)?.is_none() {
            time::sleep(RETRY_INTERVAL).await;
        }
    }

    let request = workload::DeployRequest {
        request_id: RequestId::new(),
        spec: service(options)?,
        expect: None,
    };
    while started(
        client
            .post::<_, Inspection>(route::WORKLOADS, &request)
            .await,
    )?
    .is_none()
    {
        time::sleep(RETRY_INTERVAL).await;
    }

    for name in &options.ledgers {
        let tail = route::ledger_tail(name.as_ref());
        while started(client.get::<Tail>(&tail).await)?.is_none() {
            time::sleep(RETRY_INTERVAL).await;
        }
    }

    for socket in options.sockets() {
        while !socket.try_exists()? {
            time::sleep(RETRY_INTERVAL).await;
        }
    }
    Ok(())
}

fn service(options: &Options) -> Result<workload::Spec> {
    let ledgers: Vec<_> = options
        .ledgers
        .iter()
        .map(|ledger| json!({ "name": ledger, "access": "append", "assign": true }))
        .collect();
    let buckets: Vec<_> = options
        .buckets
        .iter()
        .map(|bucket| json!({ "name": bucket, "access": "write" }))
        .collect();
    let mut spec = json!({
        "name": options.name,
        "kind": "service",
        "image": IMAGE,
        "replicas": options.replicas,
        "restart": "on_failure",
        "egress": "none",
        "ledgers": ledgers,
        "buckets": buckets,
        "disruption": { "handover_ms": options.handover_ms },
    });
    if let Some(program) = &options.program {
        spec["argv"] = json!(program.argv);
    }

    if let Some(path) = options.volume() {
        spec["volumes"] = json!({
            VOLUME: { "path": path, "size_mib": VOLUME_MIB, "rebuild": true },
        });
    }

    if let Some(service) = options.service()? {
        spec["private_network"] = json!({
            "network": NETWORK,
            "provide": [service],
            "allow": [service],
        });
    }
    Ok(serde_json::from_value(spec)?)
}

// The holder of the first ledger has a name of its own.
fn network(options: &Options, service: ServicePort) -> Result<NetworkSpec> {
    let name = service.service.clone();
    let holder = options.ledgers.first().cloned();
    Ok(NetworkSpec {
        name: NETWORK.parse()?,
        services: vec![service],
        holders: holder
            .into_iter()
            .map(|ledger| (name.clone(), ledger))
            .collect(),
        addresses: BTreeMap::new(),
        imports: Vec::new(),
    })
}

// `None` while the API, the leader, or a sequencer starts.
fn started<T>(answer: capsid_client::Result<T>) -> Result<Option<T>> {
    match answer.map_err(Error::from) {
        Ok(answer) => Ok(Some(answer)),
        Err(error) if matches!(error.category(), Category::Busy | Category::NotFound) => Ok(None),
        Err(error) => Err(error),
    }
}
