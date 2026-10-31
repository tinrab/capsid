use std::{collections::HashSet, sync::Arc, time::Duration};

use futures_util::StreamExt;
use reqwest::{Client, Response, StatusCode, Url, header, redirect};
use serde::Deserialize;
use tokio::time::Instant;
use zeroize::Zeroizing;

use crate::{Error, RegistryReference, Result};

pub(crate) const JSON_LIMIT: u64 = 1024 * 1024;
const TOKEN_LIMIT: u64 = 64 * 1024;
pub(crate) const ACCEPT: &str = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json";

/// Host-selected acquisition policy. Image references cannot change this policy.
#[derive(Clone)]
pub struct RegistryOptions {
    /// Explicit literal loopback authorities permitted to use HTTP in development.
    pub insecure_registries: HashSet<String>,
    /// Additional PEM root certificates, for host-managed registries and tests.
    pub root_certificates: Vec<Vec<u8>>,
    /// Whole session deadline, including metadata, token exchange, and blobs.
    pub deadline: Duration,
    /// Maximum duration of each HTTP request and its body.
    pub request_timeout: Duration,
    /// Maximum idle time between response reads.
    pub idle_timeout: Duration,
    /// Maximum connection and TLS establishment time.
    pub connect_timeout: Duration,
}

impl Default for RegistryOptions {
    fn default() -> Self {
        Self {
            insecure_registries: HashSet::new(),
            root_certificates: Vec::new(),
            deadline: Duration::from_secs(180),
            request_timeout: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(5),
        }
    }
}

/// Anonymous registry reader with verified TLS and bounded explicit redirects.
#[derive(Clone)]
pub struct RegistryClient {
    pub(crate) client: Client,
    options: Arc<RegistryOptions>,
}

/// A registry login, exchanged for a pull token and never sent elsewhere.
pub struct Credentials {
    /// Registry account name.
    pub username: String,
    /// Password or access token.
    pub password: Zeroizing<Vec<u8>>,
}

impl Credentials {
    fn basic(&self) -> Result<header::HeaderValue> {
        if self.username.contains(':') {
            return Err(Error::Invalid("registry username cannot contain a colon"));
        }
        let mut pair = Zeroizing::new(self.username.as_bytes().to_vec());
        pair.push(b':');
        pair.extend_from_slice(&self.password);
        let encoded = Zeroizing::new(format!("Basic {}", base64(&pair)));
        let mut value = header::HeaderValue::from_str(&encoded)
            .map_err(|_| Error::Invalid("invalid registry credentials"))?;
        value.set_sensitive(true);
        Ok(value)
    }
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let value = chunk.iter().enumerate().fold(0u32, |value, (index, byte)| {
            value | u32::from(*byte) << (16 - 8 * index)
        });
        for index in 0..4 {
            if index <= chunk.len() {
                output.push(char::from(
                    ALPHABET[(value >> (18 - 6 * index) & 0x3f) as usize],
                ));
            } else {
                output.push('=');
            }
        }
    }
    output
}

/// One repository-scoped acquisition. Authentication lives only in this session.
pub struct RegistrySession {
    pub(crate) client: RegistryClient,
    pub(crate) reference: RegistryReference,
    origin: Url,
    pub(crate) deadline: Instant,
    token: Option<header::HeaderValue>,
    login: Option<header::HeaderValue>,
}

/// Which authorization a request may carry.
#[derive(Clone, Copy)]
enum Authorization {
    /// The session's pull token, sent only to the registry origin.
    Token,
    /// The registry login, sent only to the token realm's origin.
    Login,
}

impl RegistryClient {
    /// Validate host policy and construct a client without ambient proxy or login state.
    pub fn create(mut options: RegistryOptions) -> Result<Self> {
        for (duration, maximum) in [
            (options.deadline, 180),
            (options.request_timeout, 60),
            (options.idle_timeout, 10),
            (options.connect_timeout, 5),
        ] {
            if duration.is_zero() || duration > Duration::from_secs(maximum) {
                return Err(Error::Invalid("unsupported registry deadline"));
            }
        }
        if options.insecure_registries.len() > 16 || options.root_certificates.len() > 16 {
            return Err(Error::Limit("host registry policy limit"));
        }
        let mut insecure = HashSet::new();
        for authority in &options.insecure_registries {
            let url = Url::parse(&format!("http://{authority}/"))
                .map_err(|_| Error::Invalid("invalid loopback registry authority"))?;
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
                return Err(Error::Invalid(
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
            .timeout(options.request_timeout)
            .read_timeout(options.idle_timeout)
            .connect_timeout(options.connect_timeout)
            .user_agent("cell-registry/0.1.0");
        for pem in &options.root_certificates {
            if pem.len() > 64 * 1024 {
                return Err(Error::Limit("root certificate byte limit"));
            }
            let certificate = reqwest::Certificate::from_pem(pem)
                .map_err(|_| Error::Invalid("invalid root certificate"))?;
            builder = builder.tls_certs_merge([certificate]);
        }
        Ok(Self {
            client: builder.build().map_err(|_| Error::Transport)?,
            options: Arc::new(options),
        })
    }

    /// Start an acquisition with a fresh whole-operation deadline and token scope.
    pub fn session(
        &self,
        reference: RegistryReference,
        credentials: Option<&Credentials>,
    ) -> Result<RegistrySession> {
        let http = Url::parse(&format!("http://{}/", reference.host()))
            .map_err(|_| Error::Invalid("invalid registry authority"))?;
        let origin = if self.check_url(&http).is_ok() {
            http
        } else {
            Url::parse(&format!("https://{}/", reference.host()))
                .map_err(|_| Error::Invalid("invalid registry authority"))?
        };
        self.check_url(&origin)?;
        Ok(RegistrySession {
            client: self.clone(),
            reference,
            origin,
            deadline: Instant::now() + self.options.deadline,
            token: None,
            login: credentials.map(Credentials::basic).transpose()?,
        })
    }

    fn check_url(&self, url: &Url) -> Result<()> {
        if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
            return Err(Error::Invalid(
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
            _ => Err(Error::Invalid("registry transport requires verified HTTPS")),
        }
    }
}

impl RegistrySession {
    pub(crate) async fn get(&mut self, kind: &str, selector: &str) -> Result<Response> {
        let url = self
            .origin
            .join(&format!(
                "v2/{}/{kind}/{selector}",
                self.reference.repository()
            ))
            .map_err(|_| Error::Invalid("invalid registry endpoint"))?;
        let accept = if kind == "manifests" {
            ACCEPT
        } else {
            "application/octet-stream, application/json"
        };
        let mut response = self
            .request(url.clone(), Authorization::Token, accept)
            .await?;
        if response.status() == StatusCode::UNAUTHORIZED
            && response.url().origin() == self.origin.origin()
        {
            let (realm, service) = challenge(response.headers())?;
            let mut realm =
                Url::parse(&realm).map_err(|_| Error::Invalid("invalid token realm"))?;
            self.client.check_url(&realm)?;
            let retained = realm
                .query_pairs()
                .filter(|(key, _)| key != "scope" && key != "service")
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect::<Vec<_>>();
            realm.set_query(None);
            realm.query_pairs_mut().extend_pairs(retained).append_pair(
                "scope",
                &format!("repository:{}:pull", self.reference.repository()),
            );
            if let Some(service) = service {
                realm.query_pairs_mut().append_pair("service", &service);
            }
            let token_response = self
                .request(realm, Authorization::Login, "application/json")
                .await?;
            if !token_response.status().is_success() {
                return Err(Error::Status(token_response.status().as_u16()));
            }
            let bytes = self.bytes(token_response, TOKEN_LIMIT).await?;
            let token: Token = serde_json::from_slice(&bytes)
                .map_err(|_| Error::Invalid("invalid registry token response"))?;
            let token = token
                .token
                .filter(|value| !value.is_empty())
                .or(token.access_token.filter(|value| !value.is_empty()))
                .ok_or(Error::Invalid("token response has no token"))?;
            if token.len() > 16 * 1024 {
                return Err(Error::Limit("token byte limit"));
            }
            let mut header = header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::Invalid("invalid bearer token"))?;
            header.set_sensitive(true);
            self.token = Some(header);
            response = self.request(url, Authorization::Token, accept).await?;
        }
        if !response.status().is_success() {
            return Err(Error::Status(response.status().as_u16()));
        }
        Ok(response)
    }

    async fn request(
        &self,
        mut url: Url,
        authorization: Authorization,
        accept: &str,
    ) -> Result<Response> {
        let first = url.origin();
        for hop in 0..=5 {
            self.client.check_url(&url)?;
            let mut attempt = 0;
            let response = loop {
                let mut request = self
                    .client
                    .client
                    .get(url.clone())
                    .header(header::ACCEPT, accept)
                    .header(header::ACCEPT_ENCODING, "identity");
                let credential = match authorization {
                    Authorization::Token if url.origin() == self.origin.origin() => {
                        self.token.as_ref()
                    }
                    Authorization::Login if url.origin() == first => self.login.as_ref(),
                    _ => None,
                };
                if let Some(credential) = credential {
                    request = request.header(header::AUTHORIZATION, credential.clone());
                }
                let result = tokio::time::timeout_at(self.deadline, request.send())
                    .await
                    .map_err(|_| Error::Timeout)?;
                match result {
                    Ok(response)
                        if matches!(response.status().as_u16(), 429 | 500 | 502 | 503 | 504)
                            && attempt < 2 =>
                    {
                        let delay = response
                            .headers()
                            .get(header::RETRY_AFTER)
                            .and_then(|value| value.to_str().ok())
                            .and_then(|value| value.parse::<u64>().ok());
                        if delay.is_some_and(|delay| delay > 2) {
                            return Err(Error::Status(response.status().as_u16()));
                        }
                        self.pause(
                            delay
                                .map(Duration::from_secs)
                                .unwrap_or(Duration::from_millis(200 * (attempt + 1))),
                        )
                        .await?;
                    }
                    Ok(response) => break response,
                    Err(error) if attempt < 2 && (error.is_connect() || error.is_timeout()) => {
                        self.pause(Duration::from_millis(200 * (attempt + 1)))
                            .await?
                    }
                    Err(error) => {
                        return Err(if error.is_timeout() {
                            Error::Timeout
                        } else {
                            Error::Transport
                        });
                    }
                }
                attempt += 1;
            };
            if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                return Ok(response);
            }
            if hop == 5 {
                return Err(Error::Limit("five redirects"));
            }
            let location = response
                .headers()
                .get(header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or(Error::Invalid("redirect has no location"))?;
            if location.len() > 8 * 1024 {
                return Err(Error::Limit("redirect location byte limit"));
            }
            let next = url
                .join(location)
                .map_err(|_| Error::Invalid("invalid redirect location"))?;
            if url.scheme() == "https" && next.scheme() != "https" {
                return Err(Error::Invalid("HTTPS redirects cannot downgrade transport"));
            }
            url = next;
        }
        Err(Error::Limit("five redirects"))
    }

    async fn pause(&self, duration: Duration) -> Result<()> {
        tokio::time::timeout_at(self.deadline, tokio::time::sleep(duration))
            .await
            .map_err(|_| Error::Timeout)
    }

    pub(crate) async fn bytes(&self, response: Response, maximum: u64) -> Result<Vec<u8>> {
        check_length(&response, maximum)?;
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = tokio::time::timeout_at(self.deadline, stream.next())
            .await
            .map_err(|_| Error::Timeout)?
        {
            let chunk = chunk.map_err(|error| {
                if error.is_timeout() {
                    Error::Timeout
                } else {
                    Error::Transport
                }
            })?;
            if body.len() as u64 + chunk.len() as u64 > maximum {
                return Err(Error::Limit("response body byte limit"));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

pub(crate) fn check_length(response: &Response, maximum: u64) -> Result<()> {
    if response
        .content_length()
        .is_some_and(|length| length > maximum)
    {
        return Err(Error::Limit("declared response byte limit"));
    }
    if response
        .headers()
        .get(header::CONTENT_ENCODING)
        .is_some_and(|value| value != "identity")
    {
        return Err(Error::Invalid(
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
        let value = value
            .to_str()
            .map_err(|_| Error::Invalid("invalid registry authentication challenge"))?;
        for parsed in http_auth::ChallengeParser::new(value) {
            let parsed =
                parsed.map_err(|_| Error::Invalid("invalid registry authentication challenge"))?;
            if !parsed.scheme.eq_ignore_ascii_case("Bearer") {
                continue;
            }
            let (mut realm, mut service) = (None, None);
            for (key, value) in parsed.params {
                match key.to_ascii_lowercase().as_str() {
                    "realm" if realm.is_none() => realm = Some(value.to_unescaped()),
                    "service" if service.is_none() => service = Some(value.to_unescaped()),
                    "realm" | "service" => {
                        return Err(Error::Invalid("duplicate bearer challenge parameter"));
                    }
                    _ => {}
                }
            }
            return Ok((
                realm.ok_or(Error::Invalid("bearer challenge has no realm"))?,
                service,
            ));
        }
    }
    Err(Error::Invalid(
        "registry requires unsupported authentication",
    ))
}

#[cfg(test)]
mod tests;
