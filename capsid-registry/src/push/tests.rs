use std::{
    collections::HashSet,
    error,
    fmt::Write as _,
    fs,
    sync::{Arc, Mutex},
};

use capsid_core::{len_u64, testing::Result};
use capsid_model::RegistryReference;
use capsid_oci_spec::image::MediaType;
use capsid_protocol::ContentDigest;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{RegistryClient, RegistryOptions};

const TOKEN: &str = "push-token";

#[derive(Debug, Clone)]
struct Seen {
    method: String,

    target: String,

    authorized: bool,

    body: Vec<u8>,
}

// Answers like a registry that holds `present`: a token for any scope, and
// uploads and manifests that it keeps.
struct Registry {
    present: HashSet<String>,

    seen: Vec<Seen>,
}

impl Registry {
    fn answer(&mut self, seen: &Seen, origin: &str) -> (u16, Vec<(&'static str, String)>) {
        let path = seen.target.split('?').next().unwrap_or_default().to_owned();
        if path == "/token" {
            return (200, Vec::new());
        }
        if !seen.authorized {
            return (
                401,
                vec![(
                    "WWW-Authenticate",
                    format!(r#"Bearer realm="{origin}/token",service="fake""#),
                )],
            );
        }
        match seen.method.as_str() {
            "HEAD" => {
                let digest = path.rsplit('/').next().unwrap_or_default();
                (
                    if self.present.contains(digest) {
                        200
                    } else {
                        404
                    },
                    Vec::new(),
                )
            }
            "POST" => (202, vec![("Location", "/upload/1?session=kept".to_owned())]),
            "PUT" if path == "/upload/1" => {
                let digest = seen
                    .target
                    .split("digest=")
                    .nth(1)
                    .unwrap_or_default()
                    .replace("%3A", ":");
                if ContentDigest::of(&seen.body).to_string() == digest {
                    self.present.insert(digest);
                    (201, Vec::new())
                } else {
                    (400, Vec::new())
                }
            }
            "PUT" => (201, Vec::new()),
            _ => (404, Vec::new()),
        }
    }
}

// The server runs in a spawned task, so its error must be `Send`.
type ServerResult<T = ()> = Result<T, Box<dyn error::Error + Send + Sync>>;

async fn serve(listener: TcpListener, registry: Arc<Mutex<Registry>>) -> ServerResult {
    let origin = format!("http://{}", listener.local_addr()?);
    loop {
        let (mut stream, _) = listener.accept().await?;
        let seen = read_request(&mut stream).await?;
        let (status, headers) = {
            let mut registry = registry.lock().map_err(|_| "poisoned")?;
            registry.seen.push(seen.clone());
            registry.answer(&seen, &origin)
        };
        let body = if seen.target.starts_with("/token") {
            format!(r#"{{"token":"{TOKEN}"}}"#)
        } else {
            String::new()
        };
        let mut reply = format!(
            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        for (name, value) in headers {
            write!(reply, "{name}: {value}\r\n")?;
        }
        reply.push_str("\r\n");
        reply.push_str(&body);
        stream.write_all(reply.as_bytes()).await?;
        stream.shutdown().await?;
    }
}

async fn read_request(stream: &mut TcpStream) -> ServerResult<Seen> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head)?;
    let mut lines = head.lines();
    let mut request = lines.next().unwrap_or_default().split(' ');
    let method = request.next().unwrap_or_default().to_owned();
    let target = request.next().unwrap_or_default().to_owned();
    let mut length = 0;
    let mut authorized = false;
    for line in lines {
        let Some((name, value)) = line.split_once(": ") else {
            continue;
        };
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.parse()?,
            "authorization" => authorized = value == format!("Bearer {TOKEN}"),
            _ => {}
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    Ok(Seen {
        method,
        target,
        authorized,
        body,
    })
}

#[tokio::test]
async fn test_a_push_skips_present_blobs_and_asks_for_a_push_token() -> Result {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let authority = listener.local_addr()?.to_string();
    let present = b"already there".to_vec();
    let missing = b"new layer".to_vec();
    let registry = Arc::new(Mutex::new(Registry {
        present: HashSet::from([ContentDigest::of(&present).to_string()]),
        seen: Vec::new(),
    }));
    let server = tokio::spawn(serve(listener, Arc::clone(&registry)));

    let directory = tempfile::tempdir()?;
    let client = RegistryClient::create(RegistryOptions {
        insecure_registries: HashSet::from([authority.clone()]),
        ..RegistryOptions::default()
    })?;
    let reference: RegistryReference = format!("{authority}/test/app:pushed").parse()?;
    let mut session = client.push_session(reference, None)?;
    for blob in [&present, &missing] {
        let path = directory.path().join(ContentDigest::of(blob).hex());
        fs::write(&path, blob)?;
        session
            .push_blob(&ContentDigest::of(blob), &path, len_u64(blob.len()))
            .await?;
    }
    let manifest = br#"{"schemaVersion":2}"#;
    let digest = session
        .push_manifest(manifest, &MediaType::ImageManifest)
        .await?;
    server.abort();

    assert_eq!(digest, ContentDigest::of(manifest));
    let seen = registry.lock().map_err(|_| "poisoned")?.seen.clone();
    let token = seen
        .iter()
        .find(|seen| seen.target.starts_with("/token"))
        .ok_or("no token request")?;
    assert!(
        token
            .target
            .contains("scope=repository%3Atest%2Fapp%3Apull%2Cpush")
    );
    let uploads: Vec<_> = seen
        .iter()
        .filter(|seen| seen.method == "PUT" && seen.target.starts_with("/upload/1"))
        .collect();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].body, missing);
    assert!(uploads[0].target.contains("session=kept"));
    let put = seen.last().ok_or("no requests")?;
    assert_eq!(
        (
            put.method.as_str(),
            put.target.as_str(),
            put.body.as_slice()
        ),
        ("PUT", "/v2/test/app/manifests/pushed", &manifest[..])
    );
    Ok(())
}
