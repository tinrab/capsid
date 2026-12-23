mod document;
mod error;
mod token;

use std::time::{Duration, Instant};

use aws_lc_rs::{digest, rand};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use capsid_core::units::{KIB, bytes_usize};
use capsid_protocol::time::UnixMillis;
use reqwest::{Certificate, Client, Response, StatusCode, header::CONTENT_TYPE, redirect::Policy};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::sync::Mutex;
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

pub use document::{Document, fetch_document, is_document_url};
pub use error::{Error, Result};
pub use token::{Claims, Mapping, Person};

use crate::token::{Expected, Jwks};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

// A discovery document, a key set, or a token reply.
const MAX_REPLY_BYTES: usize = bytes_usize(256 * KIB);

// An unknown key ID fetches the keys again, but no more often than this.
const KEYS_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

// RFC 8628: poll every 5 seconds unless told otherwise, and 5 more after a
// `slow_down`.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(5);

const SLOW_DOWN_DELAY: Duration = Duration::from_secs(5);

// A provider's code lifetime and polling interval are bounded, so a reply
// with absurd numbers can't hold a sign-in open, overflow its deadline, or
// have the controller poll without a pause.
const MAX_CODE_TTL: Duration = Duration::from_mins(30);

const MIN_INTERVAL: Duration = Duration::from_secs(1);

const MAX_INTERVAL: Duration = Duration::from_secs(60);

const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";

const CODE_GRANT: &str = "authorization_code";

// Of the state, nonce, and PKCE verifier of a sign-in in a browser.
const RANDOM_BYTES: usize = 32;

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

// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
#[derive(Deserialize)]
struct Discovery {
    issuer: String,

    token_endpoint: String,

    jwks_uri: String,

    #[serde(default)]
    authorization_endpoint: Option<String>,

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

    keys: Mutex<Keys>,
}

// What a controller keeps of a sign-in in a browser until the provider sends
// the person back: the state it expects back, the nonce the ID token names,
// and the PKCE verifier of the code.
pub struct Browser {
    pub state: String,

    pub nonce: String,

    pub verifier: Zeroizing<String>,
}

impl Browser {
    pub fn create() -> Result<Self> {
        Ok(Self {
            state: random()?,
            nonce: random()?,
            verifier: Zeroizing::new(random()?),
        })
    }
}

// A random value in base64url, for states, nonces, and PKCE verifiers.
pub fn random() -> Result<String> {
    let mut bytes = [0; RANDOM_BYTES];
    rand::fill(&mut bytes)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

// The S256 challenge of a PKCE verifier, RFC 7636.
pub fn challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, verifier.as_bytes()))
}

// A device code the provider issued: the person enters `user_code` at
// `verification_uri`, and the controller polls with `device_code`.
// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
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
            .clamp(MIN_INTERVAL, MAX_INTERVAL)
    }

    pub fn lifetime(&self) -> Duration {
        Duration::from_secs(self.expires_in).min(MAX_CODE_TTL)
    }
}

// What a poll of the token endpoint found.
pub enum Poll {
    // The person hasn't approved yet; poll again after the interval, longer
    // by `slow_down` when the provider asked or did not answer.
    Pending { slow_down: bool },

    IdToken(Zeroizing<String>),
}

// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
#[derive(Deserialize)]
struct TokenReply {
    id_token: Option<Zeroizing<String>>,
}

// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
#[derive(Deserialize)]
struct TokenError {
    error: String,

    #[serde(default)]
    error_description: Option<String>,
}

impl TokenError {
    fn reason(self) -> String {
        self.error_description.unwrap_or(self.error)
    }

    fn into_error(self) -> Error {
        Error::unauthenticated(format!(
            "the provider refused the sign-in: {}",
            self.reason()
        ))
    }
}

impl Provider {
    // Reads the provider's discovery document; one whose issuer differs from
    // the configured one, or that offers neither the device grant nor
    // sign-in in a browser, is refused.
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
        let discovery: Discovery = read(http.get(location).send().await).await?;
        if discovery.issuer != settings.issuer {
            return Err(Error::invalid(format!(
                "the provider names its issuer {}, not {}",
                discovery.issuer, settings.issuer
            )));
        }

        if discovery.device_authorization_endpoint.is_none()
            && discovery.authorization_endpoint.is_none()
        {
            return Err(Error::unsupported(
                "the provider offers neither the device authorization grant nor an authorization endpoint",
            ));
        }

        Ok(Self {
            http,
            settings,
            discovery,
            keys: Mutex::new(Keys {
                jwks: Jwks::default(),
                fetched: None,
            }),
        })
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    fn scope(&self) -> String {
        SCOPES
            .iter()
            .copied()
            .chain(self.settings.scopes.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" ")
    }

    // Asks the provider for a device code for a person to approve.
    pub async fn start(&self) -> Result<DeviceCode> {
        let endpoint = self
            .discovery
            .device_authorization_endpoint
            .as_deref()
            .ok_or_else(|| {
                Error::unsupported(
                    "the provider offers no device authorization grant; sign in in a browser",
                )
            })?;
        let form = self.form(&[("scope", &self.scope())]);
        let sent = self
            .http
            .post(endpoint)
            .header(CONTENT_TYPE, FORM)
            .body(form)
            .send()
            .await;
        read(sent).await
    }

    // Asks the token endpoint for an ID token, which the provider gives or
    // refuses.
    async fn token(
        &self,
        fields: &[(&str, &str)],
    ) -> Result<Result<Zeroizing<String>, TokenError>> {
        let reply = self
            .http
            .post(&self.discovery.token_endpoint)
            .header(CONTENT_TYPE, FORM)
            .body(self.form(fields))
            .send()
            .await
            .map_err(Error::Request)?;
        let status = reply.status();
        if status.is_server_error() {
            return Err(Error::busy(format!("the provider answered {status}")));
        }

        if status != StatusCode::OK {
            return Ok(Err(body(reply).await?));
        }

        let reply: TokenReply = body(reply).await?;
        reply
            .id_token
            .map(Ok)
            .ok_or_else(|| Error::unsupported("the provider sent no ID token"))
    }

    // Asks once whether the person approved the device code.
    pub async fn poll(&self, code: &DeviceCode) -> Result<Poll> {
        let asked = self
            .token(&[
                ("grant_type", DEVICE_GRANT),
                ("device_code", code.device_code.as_str()),
            ])
            .await;
        let refused = match asked {
            Ok(Ok(token)) => return Ok(Poll::IdToken(token)),
            Ok(Err(refused)) => refused,
            // RFC 8628 has a client back off and ask again. A gateway before
            // the provider may answer with a page that isn't JSON.
            Err(error) if error.is_busy() => return Ok(Poll::Pending { slow_down: true }),
            Err(error) => return Err(error),
        };
        match refused.error.as_str() {
            "authorization_pending" => Ok(Poll::Pending { slow_down: false }),
            "slow_down" => Ok(Poll::Pending { slow_down: true }),
            // Entra ID names a declined sign-in `authorization_declined`.
            "access_denied" | "authorization_declined" => Err(Error::denied(format!(
                "the sign-in was declined at the provider: {}",
                refused.reason()
            ))),
            "expired_token" => Err(Error::timed_out("the sign-in code expired before approval")),
            _ => Err(refused.into_error()),
        }
    }

    // Where a browser goes to sign the person in, and comes back to
    // `redirect_uri` with a code.
    pub fn authorize(&self, redirect_uri: &str, browser: &Browser) -> Result<String> {
        let endpoint = self
            .discovery
            .authorization_endpoint
            .as_deref()
            .ok_or_else(|| Error::unsupported("the provider offers no sign-in in a browser"))?;
        let mut url = Url::parse(endpoint).map_err(|error| {
            Error::invalid("the provider's authorization endpoint is not a URL").with_source(error)
        })?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.settings.client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("scope", &self.scope())
            .append_pair("state", &browser.state)
            .append_pair("nonce", &browser.nonce)
            .append_pair("code_challenge", &challenge(&browser.verifier))
            .append_pair("code_challenge_method", "S256");
        Ok(url.into())
    }

    // Exchanges the code the provider sent the browser back with for the
    // claims of its ID token, which has to name the sign-in's nonce.
    pub async fn redeem(
        &self,
        code: &str,
        redirect_uri: &str,
        browser: &Browser,
        now: UnixMillis,
    ) -> Result<Claims> {
        let token = self
            .token(&[
                ("grant_type", CODE_GRANT),
                ("code", code),
                ("redirect_uri", redirect_uri),
                ("code_verifier", browser.verifier.as_str()),
            ])
            .await?
            .map_err(TokenError::into_error)?;
        let claims = self.verify(&token, now).await?;
        if claims.0.get("nonce").and_then(serde_json::Value::as_str) != Some(&browser.nonce) {
            return Err(Error::unauthenticated(
                "the ID token names another sign-in's nonce",
            ));
        }
        Ok(claims)
    }

    // The claims of an ID token this provider issued to this client; a key
    // the provider published since the last fetch is fetched.
    pub async fn verify(&self, id_token: &str, now: UnixMillis) -> Result<Claims> {
        let kid = token::key_id(id_token)?;
        let mut keys = self.keys.lock().await;
        let fetch = match keys.fetched {
            None => true,
            Some(fetched) => {
                fetched.elapsed() >= KEYS_REFRESH_INTERVAL && !keys.jwks.has(kid.as_deref())
            }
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
    interval + SLOW_DOWN_DELAY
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

async fn body<T: DeserializeOwned>(reply: Response) -> Result<T> {
    let bytes = limited(reply, MAX_REPLY_BYTES)
        .await
        .map_err(Error::Request)?
        .ok_or_else(|| Error::busy("the provider's reply is too large"))?;
    serde_json::from_slice(&bytes).map_err(Error::Reply)
}

// The body of a reply, or `None` when it is longer than `max` bytes.
async fn limited(mut reply: Response, max: usize) -> reqwest::Result<Option<Vec<u8>>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = reply.chunk().await? {
        bytes.extend_from_slice(&chunk);
        if bytes.len() > max {
            return Ok(None);
        }
    }
    Ok(Some(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_polling_interval_is_never_zero_or_absurd() {
        for (interval, expected) in [
            (Some(0), MIN_INTERVAL),
            (Some(7), Duration::from_secs(7)),
            (Some(u64::MAX), MAX_INTERVAL),
            (None, DEFAULT_INTERVAL),
        ] {
            let code = DeviceCode {
                device_code: Zeroizing::new("code".to_owned()),
                user_code: "ABCD".to_owned(),
                verification_uri: "https://id.example/device".to_owned(),
                verification_uri_complete: None,
                expires_in: 600,
                interval,
            };
            assert_eq!(code.interval(), expected);
        }
    }
}
