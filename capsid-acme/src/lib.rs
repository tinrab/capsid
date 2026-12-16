mod challenges;
mod client;
mod error;

use std::{borrow::Cow, time::Duration};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use capsid_identity::acme::{generate_key, signing_request};
use capsid_model::time::UnixMillis;
use instant_acme::{
    Account, AccountCredentials, AuthorizationStatus, CertificateIdentifier, ChallengeType,
    ExternalAccountKey, Identifier, NewAccount, NewOrder, Order, OrderStatus, RetryPolicy,
};
use time::OffsetDateTime;
use zeroize::Zeroizing;

pub use challenges::Challenges;
pub use error::{Error, Result};

use crate::client::Http;

// How long a CA may take to validate a challenge and to issue.
const ORDER_TIMEOUT: Duration = Duration::from_secs(120);

const POLL_DELAY: Duration = Duration::from_millis(500);

const POLL_BACKOFF: f32 = 1.5;

// Where a CA is, and the roots of its HTTPS certificate when it is private.
#[derive(Debug, Clone)]
pub struct Directory {
    pub url: String,

    pub roots: Option<String>,
}

// An external account binding: the key ID and the HMAC key in base64url, as
// the CA gives it.
pub struct Binding {
    pub key_id: String,

    pub hmac_key: Zeroizing<String>,
}

// A certificate the CA issued, with the key it is for, in PKCS#8.
pub struct Obtained {
    pub chain: String,

    pub key: Zeroizing<Vec<u8>>,
}

// When the CA suggests renewing a certificate, and when to ask again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    pub start: UnixMillis,

    pub end: UnixMillis,

    pub ask_again: Duration,
}

// Registers a new account and returns its credentials, which hold its key, as
// JSON for the caller to keep sealed.
pub async fn register(
    directory: &Directory,
    contact: &str,
    binding: Option<&Binding>,
) -> Result<Zeroizing<String>> {
    let contact = format!("mailto:{contact}");
    let binding = binding
        .map(|binding| {
            let key = Zeroizing::new(
                URL_SAFE_NO_PAD
                    .decode(binding.hmac_key.as_bytes())
                    .map_err(|_| {
                        Error::invalid("the external account binding's HMAC key is not base64url")
                    })?,
            );
            Ok::<_, Error>(ExternalAccountKey::new(binding.key_id.clone(), &key))
        })
        .transpose()?;
    let (_, credentials) =
        Account::builder_with_http(Box::new(Http::create(directory.roots.as_deref())?))
            .create(
                &NewAccount {
                    contact: &[&contact],
                    terms_of_service_agreed: true,
                    only_return_existing: false,
                },
                directory.url.clone(),
                binding.as_ref(),
            )
            .await?;
    Ok(Zeroizing::new(
        serde_json::to_string(&credentials).map_err(Error::Credentials)?,
    ))
}

async fn account(directory: &Directory, credentials: &str) -> Result<Account> {
    let credentials: AccountCredentials =
        serde_json::from_str(credentials).map_err(Error::Credentials)?;
    Ok(
        Account::builder_with_http(Box::new(Http::create(directory.roots.as_deref())?))
            .from_credentials(credentials)
            .await?,
    )
}

// Orders a certificate for `host`, answers its TLS-ALPN-01 challenge through
// `challenges`, and returns it with its new key. `replaces` names the
// certificate it renews, by its ARI identifier.
pub async fn order(
    directory: &Directory,
    credentials: &str,
    host: &str,
    replaces: Option<&str>,
    challenges: &Challenges,
) -> Result<Obtained> {
    let account = account(directory, credentials).await?;
    let identifiers = [Identifier::Dns(host.to_owned())];
    let mut order = match replaces.and_then(identifier) {
        Some(replaced) => {
            match account
                .new_order(&NewOrder::new(&identifiers).replaces(replaced))
                .await
            {
                // A CA without renewal information doesn't take `replaces`.
                Err(instant_acme::Error::Unsupported(_)) => {
                    account.new_order(&NewOrder::new(&identifiers)).await?
                }
                ordered => ordered?,
            }
        }
        None => account.new_order(&NewOrder::new(&identifiers)).await?,
    };

    let _held = authorize(&mut order, host, challenges).await?;
    let retries = RetryPolicy::new()
        .initial_delay(POLL_DELAY)
        .backoff(POLL_BACKOFF)
        .timeout(ORDER_TIMEOUT);
    let status = order.poll_ready(&retries).await?;
    if status != OrderStatus::Ready {
        return Err(Error::busy(format!(
            "the CA did not validate {host}: the order is {status:?}"
        )));
    }

    let key = generate_key()?;
    order.finalize_csr(&signing_request(&key, host)?).await?;
    let chain = order.poll_certificate(&retries).await?;
    Ok(Obtained { chain, key })
}

// Marks the order's pending challenges ready, holding their answers for the
// edges until the returned value is dropped.
async fn authorize(
    order: &mut Order,
    host: &str,
    challenges: &Challenges,
) -> Result<Vec<challenges::Held>> {
    let mut held = Vec::new();
    let mut authorizations = order.authorizations();
    while let Some(authorization) = authorizations.next().await {
        let mut authorization = authorization?;
        match authorization.status {
            AuthorizationStatus::Pending => {}
            AuthorizationStatus::Valid => continue,
            status => {
                return Err(Error::busy(format!(
                    "the CA's authorization of {host} is {status:?}"
                )));
            }
        }

        let mut challenge = authorization
            .challenge(ChallengeType::TlsAlpn01)
            .ok_or_else(|| Error::unsupported("the CA offers no TLS-ALPN-01 challenge"))?;
        let digest = challenge.key_authorization().digest().as_ref().to_vec();
        held.push(challenges.hold(host, digest));
        challenge.set_ready().await?;
    }
    Ok(held)
}

// The CA's renewal window for the certificate with ARI identifier
// `renewal_id`, or nothing when the CA has no renewal information.
pub async fn renewal(
    directory: &Directory,
    credentials: &str,
    renewal_id: &str,
) -> Result<Option<Window>> {
    let Some(id) = identifier(renewal_id) else {
        return Ok(None);
    };
    let account = account(directory, credentials).await?;
    match account.renewal_info(&id).await {
        Ok((info, ask_again)) => Ok(Some(Window {
            start: unix_millis(info.suggested_window.start),
            end: unix_millis(info.suggested_window.end),
            ask_again,
        })),
        Err(instant_acme::Error::Unsupported(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn identifier(renewal_id: &str) -> Option<CertificateIdentifier<'_>> {
    let (key, serial) = renewal_id.split_once('.')?;
    Some(CertificateIdentifier {
        authority_key_identifier: Cow::Borrowed(key),
        serial: Cow::Borrowed(serial),
    })
}

// A time before 1970 is no time a CA suggests; it counts as now.
fn unix_millis(at: OffsetDateTime) -> UnixMillis {
    UnixMillis::from_secs(u64::try_from(at.unix_timestamp()).unwrap_or_default())
}
