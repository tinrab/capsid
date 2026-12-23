use std::{collections::HashMap, sync::Arc};

use capsid_artifact::ArtifactCache;
use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    PendingReason, Runtime, RuntimeMode, Valid,
    image::{
        ObjectSpec,
        pull::{PullRequest, State},
    },
    registry::RegistryLogin,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_registry::RegistryClient;
use capsid_runtime::testing::drivers;
use capsid_store::testing::keyring;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

use super::*;
use crate::BuilderConcurrency;

const USERNAME: &str = "puller";

const PASSWORD: &str = "registry-password";

const TOKEN: &str = "granted";

// A registry that serves one private image: a manifest and its config, only
// to a bearer token that its token endpoint issues for the right login.
async fn private_registry() -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let authority = listener.local_addr()?.to_string();
    let config = serde_json::to_vec(
        &json!({"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}),
    )?;
    let manifest = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": ContentDigest::of(&config).to_string(),
            "size": config.len(),
        },
        "layers": [],
    }))?;
    let mut documents = HashMap::new();
    documents.insert(
        "/v2/team/app/manifests/latest".to_owned(),
        ("application/vnd.oci.image.manifest.v1+json", manifest),
    );
    documents.insert(
        format!("/v2/team/app/blobs/{}", ContentDigest::of(&config)),
        ("application/octet-stream", config),
    );
    let documents = Arc::new(documents);
    // `puller:registry-password` in Basic encoding.
    let login = "Basic cHVsbGVyOnJlZ2lzdHJ5LXBhc3N3b3Jk";
    let challenge = format!("Bearer realm=\"http://{authority}/token\",service=\"fake\"");
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                match stream.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&buffer[..read]),
                }
            }
            let request = String::from_utf8_lossy(&request).into_owned();
            let path = request
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .split('?')
                .next()
                .unwrap_or_default()
                .to_owned();
            let authorization = request
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("authorization")
                        .then(|| value.trim().to_owned())
                })
                .unwrap_or_default();
            let reply = if path == "/token" {
                if authorization == login {
                    respond(
                        "200 OK",
                        "application/json",
                        "",
                        &serde_json::to_vec(&json!({"token": TOKEN})).unwrap_or_default(),
                    )
                } else {
                    respond("401 Unauthorized", "application/json", "", b"{}")
                }
            } else if authorization != format!("Bearer {TOKEN}") {
                respond(
                    "401 Unauthorized",
                    "application/json",
                    &format!("www-authenticate: {challenge}\r\n"),
                    b"{}",
                )
            } else if let Some((media, bytes)) = documents.get(&path) {
                respond(
                    "200 OK",
                    media,
                    &format!("docker-content-digest: {}\r\n", ContentDigest::of(bytes)),
                    bytes,
                )
            } else {
                respond("404 Not Found", "application/json", "", b"{}")
            };
            let _ = stream.write_all(&reply).await;
            let _ = stream.shutdown().await;
        }
    });
    Ok(authority)
}

fn respond(status: &str, media: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut reply = format!(
        "HTTP/1.1 {status}\r\ncontent-type: {media}\r\ncontent-length: {}\r\nconnection: close\r\n{headers}\r\n",
        body.len()
    )
    .into_bytes();
    reply.extend_from_slice(body);
    reply
}

#[tokio::test]
async fn test_a_private_image_one_project_pulled_is_refused_to_a_project_without_a_login() -> Result
{
    let registry = private_registry().await?;
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = keyring(&mut store)?;
    store.put_secret(
        RequestId::new(),
        &key,
        "registry",
        None,
        PASSWORD.as_bytes(),
        UnixMillis::now(),
    )?;
    let reference: RegistryReference = format!("{registry}/team/app:latest").parse()?;
    store.put_registry_login(&Valid::create(RegistryLogin {
        registry: reference.registry().to_owned(),
        username: USERNAME.into(),
        secret: "registry".parse()?,
    })?)?;
    let client = RegistryClient::create(registry_options(vec![registry], &[])?)?;

    let owner = registry_login(&store, &key, ProjectId::DEFAULT, &reference)?;
    assert!(owner.is_some());
    client
        .session(reference.clone(), owner.as_ref())?
        .resolve()
        .await?;

    let other = registry_login(&store, &key, ProjectId::new(), &reference)?;
    assert!(other.is_none());
    let refused = client.session(reference, other.as_ref())?.resolve().await;
    assert!(
        matches!(refused, Err(capsid_registry::Error::Status(401))),
        "{refused:?}"
    );
    Ok(())
}

struct Idle;

impl AcquisitionAdmission for Idle {
    fn reserve_acquisitions(&mut self, _reservations: Reservations) {}

    fn acquisition_wait(&self) -> capsid_error::Result<Option<PendingReason>> {
        Ok(None)
    }
}

#[test]
fn test_a_pull_that_can_not_be_imported_fails_and_lets_the_next_one_go_on() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path());
    ArtifactCache::create(&root, None)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.controller_db())?)?;
    let key = keyring(&mut store)?;
    let requests = [RequestId::new(), RequestId::new()];
    let mut journal = PullJournal::open(&root)?;
    for request_id in requests {
        let operation = PullOperation {
            request: PullRequest {
                request_id,
                reference: "registry.example/app:1".parse()?,
                runtime: Runtime::Firecracker,
            },
            project: ProjectId::DEFAULT,
            state: State::Transferring,
            selection: None,
            archive: Some(ObjectSpec {
                digest: ContentDigest::of(b"archive"),
                bytes: 7,
            }),
            preparation: None,
        };
        journal.insert_pull(request_id, ProjectId::DEFAULT, "app", &operation)?;
    }

    // The daemon restarted without its guest assets.
    let mut images = Controller::open(
        &root,
        RuntimeMode::Confined,
        drivers(),
        None,
        BuilderConcurrency::default(),
    )?;
    let mut pulls = Puller::open(&root, RegistryOptions::default())?;
    pulls.poll(
        &mut images,
        Launch {
            store: &mut store,
            admission: &mut Idle,
            keyring: &key,
        },
    )?;
    for request in requests {
        let state = pulls.find(request)?.state;
        assert!(matches!(state, State::Failed { .. }), "{state:?}");
    }
    Ok(())
}
