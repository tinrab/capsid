mod error;
mod token;

use std::time::{Duration, Instant};

use reqwest::{Certificate, Client, Response, StatusCode, header::CONTENT_TYPE, redirect::Policy};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::sync::Mutex;
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

pub use error::{Error, Result};
pub use token::{Claims, Mapping, Person};

use token::{Expected, Jwks};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

// A discovery document, a key set, or a token reply.
const MAX_REPLY_BYTES: usize = 256 * 1024;

// An unknown key ID fetches the keys again, but no more often than this.
const KEYS_REFRESH: Duration = Duration::from_secs(60);

// RFC 8628: poll every 5 seconds unless told otherwise, and 5 more after a
// `slow_down`.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(5);

const SLOW_DOWN: Duration = Duration::from_secs(5);

// A provider's code lifetime and polling interval are capped, so a reply
// with absurd numbers can't hold a sign-in open or overflow its deadline.
const MAX_CODE_LIFETIME: Duration = Duration::from_mins(30);

const MAX_INTERVAL: Duration = Duration::from_secs(60);

const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";

const DISCOVERY: &str = ".well-known/openid-configuration";

const SCOPES: [&str; 3] = ["openid", "email", "profile"];

const FORM: &str = "application/x-www-form-urlencoded";

// What a controller knows of a provider to sign people in through it.
#[derive(Clone, PartialEq, Eq)]
pub struct Settings {
    pub issuer: String,

    pub client_id: String,

    pub client_secret: Option<Zeroizing<String>>,

    // Scopes asked for beside `openid email profile`, such as `groups`.
    pub scopes: Vec<String>,

    // PEM roots for a provider on a private CA, beside the platform's.
    pub roots: Option<String>,
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,

    token_endpoint: String,

    jwks_uri: String,

    #[serde(default)]
    device_authorization_endpoint: Option<String>,
}

struct Keys {
    jwks: Jwks,

    fetched: Option<Instant>,
}

// A provider that a controller signs people in through, with its discovery
// document and the keys it last published.
pub struct Provider {
    http: Client,

    settings: Settings,

    discovery: Discovery,

    device_endpoint: String,

    keys: Mutex<Keys>,
}

// A device code the provider issued: the person enters `user_code` at
// `verification_uri`, and the controller polls with `device_code`.
#[derive(Deserialize)]
pub struct DeviceCode {
    pub device_code: Zeroizing<String>,

    pub user_code: String,

    // Google names it `verification_url`.
    #[serde(alias = "verification_url")]
    pub verification_uri: String,

    #[serde(default)]
    pub verification_uri_complete: Option<String>,

    pub expires_in: u64,

    #[serde(default)]
    pub interval: Option<u64>,
}

impl DeviceCode {
    pub fn interval(&self) -> Duration {
        self.interval
            .map_or(DEFAULT_INTERVAL, Duration::from_secs)
            .min(MAX_INTERVAL)
    }

    pub fn lifetime(&self) -> Duration {
        Duration::from_secs(self.expires_in).min(MAX_CODE_LIFETIME)
    }
}

// What a poll of the token endpoint found.
pub enum Poll {
    // The person hasn't approved yet; poll again after the interval, longer
    // by `slow_down` when the provider asked.
    Pending { slow_down: bool },

    IdToken(Zeroizing<String>),
}

#[derive(Deserialize)]
struct TokenReply {
    id_token: Option<Zeroizing<String>>,
}

#[derive(Deserialize)]
struct TokenError {
    error: String,

    #[serde(default)]
    error_description: Option<String>,
}

impl Provider {
    // Reads the provider's discovery document; one whose issuer differs from
    // the configured one, or that offers no device grant, is refused.
    pub async fn discover(settings: Settings) -> Result<Self> {
        let issuer = Url::parse(&settings.issuer)
            .map_err(|error| Error::invalid("the issuer is not a URL").with_source(error))?;
        if issuer.scheme() != "https" {
            return Err(Error::invalid("an issuer is an https URL"));
        }

        let mut builder = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(Policy::none());
        if let Some(roots) = &settings.roots {
            let roots = Certificate::from_pem_bundle(roots.as_bytes()).map_err(Error::Roots)?;
            builder = builder.tls_certs_merge(roots);
        }

        let http = builder.build().map_err(Error::Client)?;
        let location = format!("{}/{DISCOVERY}", settings.issuer.trim_end_matches('/'));
        let mut discovery: Discovery = read(http.get(location).send().await).await?;
        if discovery.issuer != settings.issuer {
            return Err(Error::invalid(format!(
                "the provider names its issuer {}, not {}",
                discovery.issuer, settings.issuer
            )));
        }

        let device_endpoint = discovery
            .device_authorization_endpoint
            .take()
            .ok_or_else(|| {
                Error::unsupported("the provider offers no device authorization grant")
            })?;
        Ok(Self {
            http,
            settings,
            discovery,
            device_endpoint,
            keys: Mutex::new(Keys {
                jwks: Jwks::default(),
                fetched: None,
            }),
        })
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    // Asks the provider for a device code for a person to approve.
    pub async fn start(&self) -> Result<DeviceCode> {
        let scope = SCOPES
            .iter()
            .copied()
            .chain(self.settings.scopes.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" ");
        let form = self.form(&[("scope", &scope)]);
        let sent = self
            .http
            .post(&self.device_endpoint)
            .header(CONTENT_TYPE, FORM)
            .body(form)
            .send()
            .await;
        read(sent).await
    }

    // Asks once whether the person approved the device code.
    pub async fn poll(&self, code: &DeviceCode) -> Result<Poll> {
        let form = self.form(&[
            ("grant_type", DEVICE_GRANT),
            ("device_code", code.device_code.as_str()),
        ]);
        let reply = self
            .http
            .post(&self.discovery.token_endpoint)
            .header(CONTENT_TYPE, FORM)
            .body(form)
            .send()
            .await
            .map_err(Error::Request)?;
        if reply.status() == StatusCode::OK {
            let reply: TokenReply = body(reply).await?;
            let token = reply
                .id_token
                .ok_or_else(|| Error::unsupported("the provider sent no ID token"))?;
            return Ok(Poll::IdToken(token));
        }

        let failed: TokenError = body(reply).await?;
        let reason = || {
            failed
                .error_description
                .clone()
                .unwrap_or_else(|| failed.error.clone())
        };
        match failed.error.as_str() {
            "authorization_pending" => Ok(Poll::Pending { slow_down: false }),
            "slow_down" => Ok(Poll::Pending { slow_down: true }),
            // Entra ID names a declined sign-in `authorization_declined`.
            "access_denied" | "authorization_declined" => Err(Error::denied(format!(
                "the sign-in was declined at the provider: {}",
                reason()
            ))),
            "expired_token" => Err(Error::timed_out("the sign-in code expired before approval")),
            _ => Err(Error::unauthenticated(format!(
                "the provider refused the sign-in: {}",
                reason()
            ))),
        }
    }

    // The claims of an ID token this provider issued to this client; a key
    // the provider published since the last fetch is fetched.
    pub async fn verify(&self, id_token: &str, now: u64) -> Result<Claims> {
        let kid = token::key_id(id_token)?;
        let mut keys = self.keys.lock().await;
        let fetch = match keys.fetched {
            None => true,
            Some(fetched) => fetched.elapsed() >= KEYS_REFRESH && !keys.jwks.has(kid.as_deref()),
        };
        if fetch {
            keys.jwks = read(self.http.get(&self.discovery.jwks_uri).send().await).await?;
            keys.fetched = Some(Instant::now());
        }

        let expected = Expected {
            issuer: &self.settings.issuer,
            client_id: &self.settings.client_id,
        };
        token::verify(id_token, &keys.jwks, expected, now)
    }

    // A form body with the client's credentials.
    fn form(&self, fields: &[(&str, &str)]) -> String {
        let mut form = form_urlencoded::Serializer::new(String::new());
        form.append_pair("client_id", &self.settings.client_id);
        if let Some(secret) = &self.settings.client_secret {
            form.append_pair("client_secret", secret);
        }

        form.extend_pairs(fields);
        form.finish()
    }
}

// The poll delay after a `slow_down`.
pub fn slowed(interval: Duration) -> Duration {
    interval + SLOW_DOWN
}

async fn read<T: DeserializeOwned>(sent: reqwest::Result<Response>) -> Result<T> {
    let reply = sent.map_err(Error::Request)?;
    if !reply.status().is_success() {
        return Err(Error::busy(format!(
            "the provider answered {} at {}",
            reply.status(),
            reply.url()
        )));
    }
    body(reply).await
}

async fn body<T: DeserializeOwned>(mut reply: Response) -> Result<T> {
    let mut bytes = Vec::new();
    while let Some(chunk) = reply.chunk().await.map_err(Error::Request)? {
        bytes.extend_from_slice(&chunk);
        if bytes.len() > MAX_REPLY_BYTES {
            return Err(Error::busy("the provider's reply is too large"));
        }
    }
    serde_json::from_slice(&bytes).map_err(Error::Reply)
}
