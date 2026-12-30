use std::{path::Path, time::Duration};

use bytes::{Bytes, BytesMut};
use capsid_core::units::{GIB, KIB, MIB, bytes_usize};
use capsid_model::{
    offsite::{Address, Credentials, Location},
    time::UnixMillis,
};
use futures_util::StreamExt as _;
use reqwest::{
    Body, Certificate, Client, Method, RequestBuilder, Response, StatusCode,
    header::CONTENT_LENGTH, redirect::Policy,
};
use rusty_s3::{Bucket as Signer, Credentials as Keys, S3Action, UrlStyle, actions::ListObjectsV2};
use tokio::{
    fs::{self, File},
    io::{AsyncWrite, AsyncWriteExt as _},
    time::sleep,
};
use tokio_util::io::ReaderStream;
use url::Url;

use crate::error::{Error, Result};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

// A connection that sends nothing for this long is given up.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

// Long enough to start a request that waited behind others, and for a clock that
// is a little off.
const SIGNED_TTL: Duration = Duration::from_mins(15);

const RETRY_DELAY: Duration = Duration::from_millis(500);

const MAX_RETRIES: u32 = 4;

const MAX_LISTING_BYTES: usize = bytes_usize(8 * MIB);

const MAX_ERROR_BYTES: usize = bytes_usize(64 * KIB);

const MAX_CODE_BYTES: usize = 64;

// The largest object that S3 takes in one request.
const MAX_OBJECT_BYTES: u64 = 5 * GIB;

// The objects below the prefix of one bucket.
#[derive(Clone)]
pub struct Bucket {
    client: Client,

    signer: Signer,

    keys: Keys,

    address: Address,

    roots: Option<String>,
}

enum Content<'a> {
    Empty,

    Bytes(Bytes),

    File { path: &'a Path, length: u64 },
}

// An object of a listing, by its name below the prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub name: String,

    pub bytes: u64,

    pub modified: Option<UnixMillis>,
}

impl Bucket {
    pub fn create(location: &Location, credentials: &Credentials) -> Result<Self> {
        let endpoint = location.endpoint()?;
        // AWS wants the bucket in the host's name, and its certificates don't
        // cover one with a dot. Other services take it in the path.
        let style = if endpoint.is_none() && !location.address.bucket.contains('.') {
            UrlStyle::VirtualHost
        } else {
            UrlStyle::Path
        };
        let endpoint = match endpoint {
            Some(endpoint) => endpoint,
            None => Url::parse(&format!("https://s3.{}.amazonaws.com", location.region))
                .map_err(|error| Error::invalid("not a region of S3").with_source(error))?,
        };
        let signer = Signer::new(
            endpoint,
            style,
            location.address.bucket.clone(),
            location.region.clone(),
        )
        .map_err(|error| Error::invalid("not the address of a bucket").with_source(error))?;
        Ok(Self {
            client: client(location.roots.as_deref())?,
            signer,
            keys: Keys::new(&credentials.access_key, &credentials.secret_key),
            address: location.address.clone(),
            roots: location.roots.clone(),
        })
    }

    // The certificates that its own is signed by, if they aren't public.
    pub fn roots(&self) -> Option<&str> {
        self.roots.as_deref()
    }

    // Nothing for one that isn't there.
    pub async fn get(&self, name: &str, limit: usize) -> Result<Option<Bytes>> {
        get(&self.client, self.signed_get(name).as_str(), limit).await
    }

    // Writes one object to `out`, and answers whether it is there. A broken
    // connection fails it, since what was written can't be taken back.
    pub async fn download(&self, name: &str, out: &mut (impl AsyncWrite + Unpin)) -> Result<bool> {
        let request = self.client.get(self.signed_get(name));
        let response = request.send().await.map_err(transport)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }

        let mut chunks = accepted("read an object", response).await?.bytes_stream();
        while let Some(chunk) = chunks.next().await {
            out.write_all(&chunk.map_err(transport)?).await?;
        }

        out.flush().await?;
        Ok(true)
    }

    pub async fn put(&self, name: &str, content: Bytes) -> Result<()> {
        put(&self.client, self.signed_put(name).as_str(), content).await
    }

    pub async fn put_file(&self, name: &str, path: &Path) -> Result<()> {
        let length = fs::metadata(path).await?.len();
        if length > MAX_OBJECT_BYTES {
            return Err(Error::invalid(format!(
                "a snapshot of {} MiB is larger than an object of S3 can be",
                length / MIB
            )));
        }

        let url = self.signed_put(name);
        write(&self.client, url.as_str(), Content::File { path, length }).await
    }

    // One that isn't there counts as deleted.
    pub async fn delete(&self, name: &str) -> Result<()> {
        let url = self
            .signer
            .delete_object(Some(&self.keys), &self.address.key(name))
            .sign(SIGNED_TTL);
        let request = Request {
            action: "delete an object",
            method: Method::DELETE,
            url: url.as_str(),
            limit: MAX_ERROR_BYTES,
        };
        request.send(&self.client, Content::Empty).await?;
        Ok(())
    }

    // Every object whose name starts with `prefix`, in the order of their names.
    pub async fn list(&self, prefix: &str) -> Result<Vec<Listed>> {
        let start = self.address.key("");
        let prefix = self.address.key(prefix);
        let mut listed = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut action = self.signer.list_objects_v2(Some(&self.keys));
            action.with_prefix(prefix.as_str());
            if let Some(token) = &token {
                action.with_continuation_token(token.as_str());
            }

            let url = action.sign(SIGNED_TTL);
            let request = Request {
                action: "list its objects",
                method: Method::GET,
                url: url.as_str(),
                limit: MAX_LISTING_BYTES,
            };
            let body = request
                .send(&self.client, Content::Empty)
                .await?
                .ok_or_else(|| Error::not_found("the bucket isn't there"))?;
            let page = ListObjectsV2::parse_response(&String::from_utf8_lossy(&body)).map_err(
                |error| {
                    Error::invalid("the bucket's list of objects does not parse").with_source(error)
                },
            )?;
            listed.extend(page.contents.into_iter().filter_map(|object| {
                Some(Listed {
                    name: object.key.strip_prefix(&start)?.to_owned(),
                    bytes: object.size.unwrap_or_default(),
                    modified: object
                        .last_modified
                        .and_then(|at| UnixMillis::from_jiff(at.parse().ok()?)),
                })
            }));
            token = page.next_continuation_token;
            if token.is_none() {
                return Ok(listed);
            }
        }
    }

    // Whoever has the URL can write the object for a while.
    pub(crate) fn signed_put(&self, name: &str) -> Url {
        self.signer
            .put_object(Some(&self.keys), &self.address.key(name))
            .sign(SIGNED_TTL)
    }

    pub(crate) fn signed_get(&self, name: &str) -> Url {
        self.signer
            .get_object(Some(&self.keys), &self.address.key(name))
            .sign(SIGNED_TTL)
    }
}

pub(crate) fn client(roots: Option<&str>) -> Result<Client> {
    let mut client = Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
        .redirect(Policy::none());
    if let Some(roots) = roots {
        let roots = Certificate::from_pem_bundle(roots.as_bytes()).map_err(Error::Roots)?;
        client = client.tls_certs_merge(roots);
    }
    client.build().map_err(Error::Client)
}

// Nothing for an object that isn't there.
pub(crate) async fn get(client: &Client, url: &str, limit: usize) -> Result<Option<Bytes>> {
    let request = Request {
        action: "read an object",
        method: Method::GET,
        url,
        limit,
    };
    request.send(client, Content::Empty).await
}

pub(crate) async fn put(client: &Client, url: &str, content: Bytes) -> Result<()> {
    write(client, url, Content::Bytes(content)).await
}

async fn write(client: &Client, url: &str, content: Content<'_>) -> Result<()> {
    let request = Request {
        action: "write an object",
        method: Method::PUT,
        url,
        limit: MAX_ERROR_BYTES,
    };
    request
        .send(client, content)
        .await?
        .map(drop)
        .ok_or_else(|| Error::not_found("the bucket isn't there"))
}

// A signed request, and the most that its answer may have.
struct Request<'a> {
    action: &'static str,

    method: Method,

    url: &'a str,

    limit: usize,
}

impl Request<'_> {
    // Sends it until it is answered for good, and reads the answer. Nothing for
    // what isn't there.
    async fn send(&self, client: &Client, content: Content<'_>) -> Result<Option<Bytes>> {
        let mut retries = 0;
        loop {
            let request = client.request(self.method.clone(), self.url);
            let request = match &content {
                Content::Empty => request,
                Content::Bytes(bytes) => request.body(bytes.clone()),
                Content::File { path, length } => {
                    let pieces = ReaderStream::new(File::open(path).await?);
                    request
                        .header(CONTENT_LENGTH, *length)
                        .body(Body::wrap_stream(pieces))
                }
            };
            match answered(self.action, request, self.limit).await {
                Err(Error::Refused { status: 404, .. }) => return Ok(None),
                Err(error) if retries < MAX_RETRIES && passes(&error) => {
                    sleep(RETRY_DELAY * 2_u32.pow(retries)).await;
                    retries += 1;
                }
                done => return done.map(Some),
            }
        }
    }
}

async fn answered(action: &'static str, request: RequestBuilder, limit: usize) -> Result<Bytes> {
    let response = request.send().await.map_err(transport)?;
    read(accepted(action, response).await?, limit).await
}

// Whether the same request may succeed a moment later.
fn passes(error: &Error) -> bool {
    match error {
        Error::Request(_) => true,
        Error::Refused { status, .. } => matches!(status, 408 | 429 | 500..=599),
        _ => false,
    }
}

// The URL would show the signature, which is as good as the credentials for a
// while.
fn transport(error: reqwest::Error) -> Error {
    Error::Request(error.without_url())
}

async fn accepted(action: &'static str, response: Response) -> Result<Response> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }

    let body = read(response, MAX_ERROR_BYTES).await.unwrap_or_default();
    Err(Error::Refused {
        action,
        status: status.as_u16(),
        code: code(&String::from_utf8_lossy(&body), status),
    })
}

// What the answer calls the failure, such as `NoSuchBucket`.
fn code(body: &str, status: StatusCode) -> String {
    let named = body
        .split_once("<Code>")
        .and_then(|(_, rest)| rest.split_once("</Code>"))
        .map(|(code, _)| code)
        .filter(|code| {
            (1..=MAX_CODE_BYTES).contains(&code.len())
                && code.bytes().all(|byte| byte.is_ascii_alphanumeric())
        });
    named
        .or_else(|| status.canonical_reason())
        .map_or_else(String::new, |name| format!(" ({name})"))
}

async fn read(mut response: Response, limit: usize) -> Result<Bytes> {
    let mut bytes = BytesMut::new();
    while let Some(chunk) = response.chunk().await.map_err(transport)? {
        if bytes.len() + chunk.len() > limit {
            return Err(Error::invalid(format!(
                "the bucket answered with more than {limit} bytes"
            )));
        }

        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.freeze())
}
