use std::error;

use capsid_core::Category;
use serde_json::{Value, json};
use tokio::{io::AsyncReadExt, net::TcpListener};

use super::*;
use crate::{RegistryClient, RegistryOptions};

fn metadata(entries: &mut Vec<Metadata>, value: Value, media: &str) -> Result<Descriptor> {
    let bytes = serde_json::to_vec(&value)?;
    let descriptor: Descriptor = serde_json::from_value(json!({
        "mediaType": media, "digest": ContentDigest::of(&bytes), "size": bytes.len()
    }))?;
    entries.push(Metadata {
        descriptor: descriptor.clone(),
        bytes,
    });
    Ok(descriptor)
}

fn candidate(entries: &mut Vec<Metadata>, changes: Value) -> Result<Descriptor> {
    let mut config =
        json!({"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}});
    if let (Some(config), Some(changes)) = (config.as_object_mut(), changes.as_object()) {
        config.extend(changes.clone());
    }
    let config = metadata(entries, config, "application/vnd.oci.image.config.v1+json")?;
    metadata(
        entries,
        json!({"schemaVersion":2,"config":config,"layers":[]}),
        "application/vnd.oci.image.manifest.v1+json",
    )
}

fn select(root: &Descriptor, entries: &[Metadata]) -> Result<Descriptor> {
    selection::select(&Collected(entries), slice::from_ref(root))
}

#[test]
fn test_unsupported_config_profiles_do_not_hide_the_supported_index_entry() -> Result<()> {
    for changes in [
        json!({"variant":"v3"}),
        json!({"os.features":["required-feature"]}),
    ] {
        let mut entries = Vec::new();
        let supported = candidate(&mut entries, json!({}))?;
        let unsupported = candidate(&mut entries, changes)?;
        let root = metadata(
            &mut entries,
            json!({"schemaVersion":2,"manifests":[supported,unsupported]}),
            "application/vnd.oci.image.index.v1+json",
        )?;
        assert_eq!(select(&root, &entries)?, supported);
    }
    Ok(())
}

#[test]
fn test_unsupported_only_and_ambiguous_indexes_fail() -> Result<()> {
    let mut entries = Vec::new();
    let unsupported = candidate(&mut entries, json!({"variant":"v3"}))?;
    assert!(matches!(
        select(&unsupported, &entries),
        Err(error) if error.category() == Category::Unsupported
    ));
    let supported = candidate(&mut entries, json!({"variant":"v1"}))?;
    assert_eq!(select(&supported, &entries)?, supported);
    let other = candidate(&mut entries, json!({}))?;
    let root = metadata(
        &mut entries,
        json!({"schemaVersion":2,"manifests":[supported,other]}),
        "application/vnd.oci.image.index.v1+json",
    )?;
    assert!(select(&root, &entries).is_err());
    Ok(())
}

#[test]
fn test_index_platform_features_exclude_the_entry() -> Result<()> {
    let mut entries = Vec::new();
    let supported = candidate(&mut entries, json!({}))?;
    let mut child = serde_json::to_value(&supported)?;
    child["platform"] = json!({"os":"linux","architecture":"amd64","os.features":["required"]});
    let root = metadata(
        &mut entries,
        json!({"schemaVersion":2,"manifests":[child]}),
        "application/vnd.oci.image.index.v1+json",
    )?;
    assert!(matches!(
        select(&root, &entries),
        Err(error) if error.category() == Category::Unsupported
    ));
    Ok(())
}

#[test]
fn test_saved_resolutions_round_trip_and_reject_tampering() -> Result<()> {
    let mut entries = Vec::new();
    let manifest = candidate(&mut entries, json!({}))?;
    let wire = ResolutionWire {
        reference: "localhost/example:latest"
            .parse()
            .map_err(|_| Error::invalid("test registry reference"))?,
        root: manifest.clone(),
        manifest: manifest.clone(),
        metadata: entries,
    };
    let saved = serde_json::to_value(wire)?;
    let restored: ResolvedImage = serde_json::from_value(saved.clone())?;
    assert_eq!(restored.manifest(), &manifest);
    let mut tampered = saved.clone();
    tampered["metadata"][0]["bytes"][0] = json!(b'[');
    assert!(serde_json::from_value::<ResolvedImage>(tampered).is_err());
    let mut unknown = saved;
    unknown["selection_policy"] = json!("legacy");
    assert!(serde_json::from_value::<ResolvedImage>(unknown).is_err());
    Ok(())
}

type ServerResult = Result<Vec<String>, Box<dyn error::Error + Send + Sync>>;

// Answers one connection for each reply and returns the requests it read.
async fn serve(listener: TcpListener, replies: Vec<Vec<u8>>) -> ServerResult {
    let mut requests = Vec::new();
    for reply in replies {
        let (mut stream, _) = listener.accept().await?;
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await?);
        }
        requests.push(String::from_utf8(head)?.to_ascii_lowercase());
        stream.write_all(&reply).await?;
        stream.shutdown().await?;
    }
    Ok(requests)
}

#[tokio::test]
async fn test_an_interrupted_download_continues_where_it_stopped() -> capsid_core::testing::Result {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let authority = listener.local_addr()?.to_string();
    let reply = |head: &str, body: &[u8]| {
        [
            format!("HTTP/1.1 {head}\r\nConnection: close\r\n\r\n").as_bytes(),
            body,
        ]
        .concat()
    };
    let server = tokio::spawn(serve(
        listener,
        vec![
            reply("200 OK\r\nContent-Length: 10", b"0123"),
            reply(
                "206 Partial Content\r\nContent-Length: 6\r\nContent-Range: bytes 4-9/10",
                b"456789",
            ),
            // A registry without ranges sends the blob again from its start.
            reply("200 OK\r\nContent-Length: 10", b"0123456789"),
            reply("200 OK\r\nContent-Length: 10", b"9876543210"),
        ],
    ));
    let client = RegistryClient::create(RegistryOptions {
        insecure_registries: HashSet::from([authority.clone()]),
        ..RegistryOptions::default()
    })?;
    let mut session = client.session(format!("{authority}/test/app:1").parse()?, None)?;
    let layer: Descriptor = serde_json::from_value(json!({
        "mediaType": "application/vnd.oci.image.layer.v1.tar",
        "digest": ContentDigest::of(b"0123456789"), "size": 10
    }))?;
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("layer");
    session.download(&layer, &path).await?;
    assert_eq!(fs::read(&path).await?, b"0123456789");

    fs::write(&path, b"01").await?;
    session.download(&layer, &path).await?;
    assert_eq!(fs::read(&path).await?, b"0123456789");

    // Wrong content is not kept for a later download to build on.
    fs::write(&path, b"").await?;
    assert!(session.download(&layer, &path).await.is_err());
    assert!(!path.exists());

    let requests = server.await?.map_err(|error| error.to_string())?;
    assert!(!requests[0].contains("range:"));
    assert!(requests[1].contains("range: bytes=4-"), "{}", requests[1]);
    assert!(requests[2].contains("range: bytes=2-"), "{}", requests[2]);
    Ok(())
}
