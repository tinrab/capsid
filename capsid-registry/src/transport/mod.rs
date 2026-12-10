use std::{collections::HashSet, path::Path, sync::Arc, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use capsid_core::{len_u64, units::KIB};
use capsid_image::Limit;
use capsid_model::RegistryReference;
use capsid_oci_spec::image::MediaType;
use futures_util::StreamExt;
use reqwest::{Body, Client, Method, Response, StatusCode, Url, header, redirect};
use serde::Deserialize;
use tokio::{
    fs::File,
    time::{self, Instant},
};
use tokio_util::io::ReaderStream;
use zeroize::Zeroizing;

use crate::{Error, Result};

const MAX_TOKEN_RESPONSE_BYTES: u64 = 64 * 1024;

const MAX_TOKEN_BYTES: usize = 16 * 1024;

const MAX_REDIRECTS: usize = 5;

const MAX_REDIRECT_LOCATION_BYTES: usize = 8 * 1024;

pub(crate) const MAX_RETRIES: u32 = 2;

const MAX_RETRY_AFTER: Duration = Duration::from_secs(2);

pub(crate) const RETRY_BACKOFF: Duration = Duration::from_millis(200);

const MAX_POLICY_ENTRIES: usize = 16;

const MAX_DEADLINE: Duration = Duration::from_secs(180);

// A blob may take this much longer for its size, so that a registry that sends
// a byte now and then cannot hold a transfer open.
const MIN_BLOB_BYTES_PER_SECOND: u64 = 256 * KIB;

const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

const MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

const USER_AGENT: &str = concat!("capsid-registry/", env!("CARGO_PKG_VERSION"));

const MAX_CERTIFICATE_BYTES: usize = 64 * 1024;

const MANIFEST_TYPES: [MediaType; 4] = [
    MediaType::ImageIndex,
    MediaType::DockerManifestList,
    MediaType::ImageManifest,
    MediaType::DockerManifest,
];

const BLOB_ACCEPT: &str = "application/octet-stream, application/json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Endpoint {
    Manifests,

    Blobs,
}

impl Endpoint {
    fn path(self) -> &'static str {
        match self {
            Self::Manifests => "manifests",
            Self::Blobs => "blobs",
        }
    }

    fn accept(self) -> String {
        match self {
            Self::Manifests => MANIFEST_TYPES
                .map(|media| media.as_str().to_owned())
                .join(", "),
            Self::Blobs => BLOB_ACCEPT.to_owned(),
        }
    }
}

#[derive(Clone)]
pub struct RegistryOptions {
    pub insecure_registries: HashSet<String>,

    pub root_certificates: Vec<Vec<u8>>,

    // How long the metadata of an image may take, or a blob beyond the time
    // that its size allows.
    pub deadline: Duration,

    pub request_timeout: Duration,

    // How long a response may send nothing.
    pub idle_timeout: Duration,

    pub connect_timeout: Duration,
}

impl Default for RegistryOptions {
    fn default() -> Self {
        Self {
            insecure_registries: HashSet::new(),
            root_certificates: Vec::new(),
            deadline: MAX_DEADLINE,
            request_timeout: MAX_REQUEST_TIMEOUT,
            idle_timeout: MAX_IDLE_TIMEOUT,
            connect_timeout: MAX_CONNECT_TIMEOUT,
        }
    }
}

#[derive(Clone)]
pub struct RegistryClient {
    pub(crate) client: Client,
    options: Arc<RegistryOptions>,
}

pub struct Credentials {
    pub username: String,

    pub password: Zeroizing<Vec<u8>>,
}

impl Credentials {
    fn basic(&self) -> Result<header::HeaderValue> {
        if self.username.contains(':') {
            return Err(Error::invalid("registry username cannot contain a colon"));
        }

        let mut pair = Zeroizing::new(self.username.as_bytes().to_vec());
        pair.push(b':');
        pair.extend_from_slice(&self.password);
        let encoded = Zeroizing::new(format!("Basic {}", STANDARD.encode(&pair)));
        let mut value = header::HeaderValue::from_str(&encoded)?;
        value.set_sensitive(true);
        Ok(value)
    }
}

pub struct RegistrySession {
    pub(crate) client: RegistryClient,
    pub(crate) reference: RegistryReference,
    origin: Url,
    pub(crate) deadline: Instant,
    access: Access,
    token: Option<header::HeaderValue>,
    login: Option<header::HeaderValue>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Pull,

    Push,
}

impl Access {
    fn scope(self) -> &'static str {
        match self {
            Self::Pull => "pull",
            Self::Push => "pull,push",
        }
    }
}

// A request body that a retry can send again.
pub(crate) enum Payload<'a> {
    Bytes(&'a [u8], &'a str),

    File(&'a Path, u64),
}

impl Payload<'_> {
    async fn body(&self) -> Result<(Body, u64, String)> {
        Ok(match self {
            Self::Bytes(bytes, media) => (
                Body::from(bytes.to_vec()),
                len_u64(bytes.len()),
                (*media).to_owned(),
            ),
            Self::File(path, size) => {
                let file = File::open(path).await?;
                (
                    Body::wrap_stream(ReaderStream::new(file)),
                    *size,
                    "application/octet-stream".to_owned(),
                )
            }
        })
    }
}

#[derive(Clone, Copy)]
enum Authorization {
    Token,

    Login,
}

impl RegistryClient {
    pub fn create(mut options: RegistryOptions) -> Result<Self> {
        for (duration, maximum) in [
            (options.deadline, MAX_DEADLINE),
            (options.request_timeout, MAX_REQUEST_TIMEOUT),
            (options.idle_timeout, MAX_IDLE_TIMEOUT),
            (options.connect_timeout, MAX_CONNECT_TIMEOUT),
        ] {
            if duration.is_zero() || duration > maximum {
                return Err(Error::invalid("unsupported registry deadline"));
            }
        }

        if options.insecure_registries.len() > MAX_POLICY_ENTRIES
            || options.root_certificates.len() > MAX_POLICY_ENTRIES
        {
            return Err(Error::invalid("too many registry policy entries"));
        }

        let mut insecure = HashSet::new();
        for authority in &options.insecure_registries {
            let url = Url::parse(&format!("http://{authority}/"))?;
            let loopback = match url.host() {
                Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                _ => false,
            };
            if !loopback
                || url.path() != "/"
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(Error::invalid(
                    "HTTP registry exceptions require literal loopback authorities",
                ));
            }

            insecure.insert(url[url::Position::BeforeHost..url::Position::AfterPort].to_owned());
        }

        options.insecure_registries = insecure;
        let mut builder = Client::builder()
            .redirect(redirect::Policy::none())
            .no_proxy()
            .pool_max_idle_per_host(0)
            .connect_timeout(options.connect_timeout)
            .user_agent(USER_AGENT);
        for pem in &options.root_certificates {
            if pem.len() > MAX_CERTIFICATE_BYTES {
                return Err(Error::invalid("root certificate exceeds its byte limit"));
            }

            let certificate = reqwest::Certificate::from_pem(pem).map_err(Error::Certificate)?;
            builder = builder.tls_certs_merge([certificate]);
        }
        Ok(Self {
            client: builder.build().map_err(Error::Transport)?,
            options: Arc::new(options),
        })
    }

    pub fn session(
        &self,
        reference: RegistryReference,
        credentials: Option<&Credentials>,
    ) -> Result<RegistrySession> {
        self.open(reference, credentials, Access::Pull)
    }

    pub fn push_session(
        &self,
        reference: RegistryReference,
        credentials: Option<&Credentials>,
    ) -> Result<RegistrySession> {
        self.open(reference, credentials, Access::Push)
    }

    fn open(
        &self,
        reference: RegistryReference,
        credentials: Option<&Credentials>,
        access: Access,
    ) -> Result<RegistrySession> {
        let http = Url::parse(&format!("http://{}/", reference.host()))?;
        let origin = if self.check_url(&http).is_ok() {
            http
        } else {
            Url::parse(&format!("https://{}/", reference.host()))?
        };
        self.check_url(&origin)?;
        Ok(RegistrySession {
            client: self.clone(),
            reference,
            origin,
            deadline: Instant::now() + self.options.deadline,
            access,
            token: None,
            login: credentials.map(Credentials::basic).transpose()?,
        })
    }

    fn check_url(&self, url: &Url) -> Result<()> {
        if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
            return Err(Error::invalid(
                "registry URLs cannot contain credentials or fragments",
            ));
        }
        match url.scheme() {
            "https" => Ok(()),
            "http"
                if self
                    .options
                    .insecure_registries
                    .contains(&url[url::Position::BeforeHost..url::Position::AfterPort]) =>
            {
                Ok(())
            }
            _ => Err(Error::invalid("registry transport requires verified HTTPS")),
        }
    }
}

impl RegistrySession {
    pub(crate) fn url(&self, endpoint: Endpoint, selector: &str) -> Result<Url> {
        Ok(self.origin.join(&format!(
            "v2/{}/{}/{selector}",
            self.reference.repository(),
            endpoint.path()
        ))?)
    }

    // Gives the next step, which transfers `bytes` of a blob, its own deadline.
    pub(crate) fn begin(&mut self, bytes: u64) {
        let transfer = Duration::from_secs(bytes / MIN_BLOB_BYTES_PER_SECOND);
        self.deadline = Instant::now() + self.client.options.deadline + transfer;
    }

    // Reads from byte `offset`; a registry may ignore that and send everything.
    pub(crate) async fn get(
        &mut self,
        endpoint: Endpoint,
        selector: &str,
        offset: u64,
    ) -> Result<Response> {
        let url = self.url(endpoint, selector)?;
        let accept = endpoint.accept();
        let mut response = self
            .request(url.clone(), Authorization::Token, &accept, offset)
            .await?;
        if response.status() == StatusCode::UNAUTHORIZED
            && response.url().origin() == self.origin.origin()
        {
            self.authenticate(response.headers()).await?;
            response = self
                .request(url, Authorization::Token, &accept, offset)
                .await?;
        }

        if !response.status().is_success() {
            return Err(Error::Status(response.status().as_u16()));
        }
        Ok(response)
    }

    // Sends a request that changes the registry, authenticating once when the
    // registry asks; it follows no redirects, and a body goes again on retry.
    pub(crate) async fn write(
        &mut self,
        method: Method,
        url: Url,
        payload: Option<Payload<'_>>,
    ) -> Result<Response> {
        let mut response = self.send_write(&method, &url, payload.as_ref()).await?;
        if response.status() == StatusCode::UNAUTHORIZED && url.origin() == self.origin.origin() {
            self.authenticate(response.headers()).await?;
            response = self.send_write(&method, &url, payload.as_ref()).await?;
        }
        Ok(response)
    }

    async fn send_write(
        &self,
        method: &Method,
        url: &Url,
        payload: Option<&Payload<'_>>,
    ) -> Result<Response> {
        self.client.check_url(url)?;
        let credential = if url.origin() == self.origin.origin() {
            self.token.as_ref()
        } else {
            None
        };
        let mut attempt = 0;
        loop {
            let remaining = self.deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::deadline());
            }

            let mut request = self
                .client
                .client
                .request(method.clone(), url.clone())
                .header(header::ACCEPT_ENCODING, "identity")
                .timeout(remaining);
            if let Some(credential) = credential {
                request = request.header(header::AUTHORIZATION, credential.clone());
            }

            request = match payload {
                Some(payload) => {
                    let (body, length, media) = payload.body().await?;
                    request
                        .header(header::CONTENT_TYPE, media)
                        .header(header::CONTENT_LENGTH, length)
                        .body(body)
                }
                None => request.header(header::CONTENT_LENGTH, 0),
            };

            let result = time::timeout_at(self.deadline, request.send())
                .await
                .map_err(|_| Error::deadline())?;
            let backoff = RETRY_BACKOFF * (attempt + 1);
            match result {
                Ok(response) if retryable(response.status()) && attempt < MAX_RETRIES => {
                    let delay = retry_after(&response);
                    if delay.is_some_and(|delay| delay > MAX_RETRY_AFTER) {
                        return Err(Error::Status(response.status().as_u16()));
                    }

                    self.pause(delay.unwrap_or(backoff)).await?;
                }
                Ok(response) => return Ok(response),
                Err(error) if attempt < MAX_RETRIES && error.is_connect() => {
                    self.pause(backoff).await?;
                }
                Err(error) => return Err(error.into()),
            }

            attempt += 1;
        }
    }

    async fn authenticate(&mut self, headers: &header::HeaderMap) -> Result<()> {
        let (realm, service) = challenge(headers)?;
        let mut realm = Url::parse(&realm)?;
        self.client.check_url(&realm)?;
        let retained = realm
            .query_pairs()
            .filter(|(key, _)| key != "scope" && key != "service")
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect::<Vec<_>>();
        realm.set_query(None);
        realm.query_pairs_mut().extend_pairs(retained).append_pair(
            "scope",
            &format!(
                "repository:{}:{}",
                self.reference.repository(),
                self.access.scope()
            ),
        );
        if let Some(service) = service {
            realm.query_pairs_mut().append_pair("service", &service);
        }

        let response = self
            .request(realm, Authorization::Login, "application/json", 0)
            .await?;
        if !response.status().is_success() {
            return Err(Error::Status(response.status().as_u16()));
        }

        let token: Token =
            serde_json::from_slice(&self.bytes(response, MAX_TOKEN_RESPONSE_BYTES).await?)?;
        let token = token
            .token
            .filter(|value| !value.is_empty())
            .or_else(|| token.access_token.filter(|value| !value.is_empty()))
            .ok_or_else(|| Error::invalid("token response has no token"))?;
        if token.len() > MAX_TOKEN_BYTES {
            return Err(Error::Limit(Limit::TokenBytes));
        }

        let mut header = header::HeaderValue::from_str(&format!("Bearer {token}"))?;
        header.set_sensitive(true);
        self.token = Some(header);
        Ok(())
    }

    async fn request(
        &self,
        mut url: Url,
        authorization: Authorization,
        accept: &str,
        offset: u64,
    ) -> Result<Response> {
        let first = url.origin();
        for _ in 0..=MAX_REDIRECTS {
            self.client.check_url(&url)?;
            let credential = match authorization {
                Authorization::Token if url.origin() == self.origin.origin() => self.token.as_ref(),
                Authorization::Login if url.origin() == first => self.login.as_ref(),
                _ => None,
            };
            let response = self.send(&url, credential, accept, offset).await?;
            if !is_redirect(response.status()) {
                return Ok(response);
            }

            url = redirect(&url, &response)?;
        }
        Err(Error::Limit(Limit::Redirects))
    }

    async fn send(
        &self,
        url: &Url,
        credential: Option<&header::HeaderValue>,
        accept: &str,
        offset: u64,
    ) -> Result<Response> {
        let mut attempt = 0;
        loop {
            let mut request = self
                .client
                .client
                .get(url.clone())
                .header(header::ACCEPT, accept)
                .header(header::ACCEPT_ENCODING, "identity");
            if offset > 0 {
                request = request.header(header::RANGE, format!("bytes={offset}-"));
            }

            if let Some(credential) = credential {
                request = request.header(header::AUTHORIZATION, credential.clone());
            }

            // Only the wait for the headers; `next_chunk` bounds the body.
            let wait = self
                .client
                .options
                .request_timeout
                .min(self.deadline.saturating_duration_since(Instant::now()));
            let backoff = RETRY_BACKOFF * (attempt + 1);
            let Ok(result) = time::timeout(wait, request.send()).await else {
                if attempt == MAX_RETRIES {
                    return Err(Error::deadline());
                }

                self.pause(backoff).await?;
                attempt += 1;
                continue;
            };
            match result {
                Ok(response) if retryable(response.status()) && attempt < MAX_RETRIES => {
                    let delay = retry_after(&response);
                    if delay.is_some_and(|delay| delay > MAX_RETRY_AFTER) {
                        return Err(Error::Status(response.status().as_u16()));
                    }

                    self.pause(delay.unwrap_or(backoff)).await?;
                }
                Ok(response) => return Ok(response),
                Err(error)
                    if attempt < MAX_RETRIES && (error.is_connect() || error.is_timeout()) =>
                {
                    self.pause(backoff).await?;
                }
                Err(error) => return Err(error.into()),
            }

            attempt += 1;
        }
    }

    pub(crate) async fn pause(&self, duration: Duration) -> Result<()> {
        time::timeout_at(self.deadline, time::sleep(duration))
            .await
            .map_err(|_| Error::deadline())
    }

    pub(crate) async fn next_chunk<T>(
        &self,
        stream: &mut (impl futures_util::Stream<Item = reqwest::Result<T>> + Unpin),
    ) -> Result<Option<T>> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        let idle = self.client.options.idle_timeout;
        match time::timeout(idle.min(remaining), stream.next()).await {
            Ok(chunk) => Ok(chunk.transpose()?),
            Err(_) if remaining <= idle => Err(Error::deadline()),
            Err(_) => Err(Error::Stalled),
        }
    }

    pub(crate) async fn bytes(&self, response: Response, maximum: u64) -> Result<Vec<u8>> {
        check_length(&response, maximum)?;
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = self.next_chunk(&mut stream).await? {
            if len_u64(body.len() + chunk.len()) > maximum {
                return Err(Error::Limit(Limit::ResponseBytes));
            }

            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

fn retryable(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn retry_after(response: &Response) -> Option<Duration> {
    response
        .headers()
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}

fn redirect(url: &Url, response: &Response) -> Result<Url> {
    let location = response
        .headers()
        .get(header::LOCATION)
        .ok_or_else(|| Error::invalid("redirect has no location"))?
        .to_str()?;
    if location.len() > MAX_REDIRECT_LOCATION_BYTES {
        return Err(Error::Limit(Limit::RedirectLocationBytes));
    }

    let next = url.join(location)?;
    if url.scheme() == "https" && next.scheme() != "https" {
        return Err(Error::invalid("HTTPS redirects cannot downgrade transport"));
    }
    Ok(next)
}

pub(crate) fn check_length(response: &Response, maximum: u64) -> Result<()> {
    if response
        .content_length()
        .is_some_and(|length| length > maximum)
    {
        return Err(Error::Limit(Limit::DeclaredResponseBytes));
    }

    if response
        .headers()
        .get(header::CONTENT_ENCODING)
        .is_some_and(|value| value != "identity")
    {
        return Err(Error::invalid(
            "encoded HTTP response bodies are unsupported",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
struct Token {
    token: Option<String>,
    access_token: Option<String>,
}

fn challenge(headers: &header::HeaderMap) -> Result<(String, Option<String>)> {
    for value in headers.get_all(header::WWW_AUTHENTICATE) {
        for parsed in http_auth::ChallengeParser::new(value.to_str()?) {
            // The parser borrows its input, so its error cannot be kept as a source.
            let parsed =
                parsed.map_err(|_| Error::invalid("invalid registry authentication challenge"))?;
            if !parsed.scheme.eq_ignore_ascii_case("Bearer") {
                continue;
            }

            let (mut realm, mut service) = (None, None);
            for (key, value) in parsed.params {
                match key.to_ascii_lowercase().as_str() {
                    "realm" if realm.is_none() => realm = Some(value.to_unescaped()),
                    "service" if service.is_none() => service = Some(value.to_unescaped()),
                    "realm" | "service" => {
                        return Err(Error::invalid("duplicate bearer challenge parameter"));
                    }
                    _ => {}
                }
            }
            return Ok((
                realm.ok_or_else(|| Error::invalid("bearer challenge has no realm"))?,
                service,
            ));
        }
    }
    Err(Error::invalid(
        "registry requires unsupported authentication",
    ))
}

#[cfg(test)]
mod tests;
