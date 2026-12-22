use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use capsid_core::units::{KIB, bytes_usize};
use reqwest::{Client, StatusCode, header::ACCEPT, redirect::Policy};
use serde::Deserialize;
use tokio::net;
use url::{Host, Url};

use crate::{
    error::{Error, Result},
    limited,
};

// Draft -03 of OAuth client ID metadata documents asks for a small limit and
// a short wait.
const MAX_DOCUMENT_BYTES: usize = bytes_usize(5 * KIB);

const DOCUMENT_TIMEOUT: Duration = Duration::from_secs(5);

// What Capsid reads of a client's metadata document.
// no-slop-allow: require-deny-unknown-fields -- the client writes it, and may say more
#[derive(Debug, Deserialize)]
pub struct Document {
    pub client_id: String,

    #[serde(default)]
    pub client_name: Option<String>,

    #[serde(default)]
    pub redirect_uris: Vec<String>,

    #[serde(default)]
    pub token_endpoint_auth_method: Option<String>,
}

// Fetches the metadata document of a client whose ID is its URL, only from
// addresses that `allowed` passes, so that a client ID can't make the
// controller call into its own network. The fetch follows no redirect, and
// the document has to name the URL it came from as its client ID.
pub async fn fetch_document(client_id: &str, allowed: impl Fn(IpAddr) -> bool) -> Result<Document> {
    let url = document_url(client_id)?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| Error::invalid(format!("{client_id} names no port")))?;
    let mut builder = Client::builder()
        .timeout(DOCUMENT_TIMEOUT)
        .connect_timeout(DOCUMENT_TIMEOUT)
        .redirect(Policy::none());
    match url.host() {
        Some(Host::Domain(domain)) => {
            let addresses: Vec<SocketAddr> = net::lookup_host((domain, port))
                .await
                .map_err(|error| {
                    Error::busy(format!("{domain} does not resolve")).with_source(error)
                })?
                .filter(|address| allowed(address.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(Error::denied(format!(
                    "{domain} has no public address to fetch a client's document from"
                )));
            }

            builder = builder.resolve_to_addrs(domain, &addresses);
        }
        Some(Host::Ipv4(address)) if allowed(address.into()) => {}
        Some(Host::Ipv6(address)) if allowed(address.into()) => {}
        _ => {
            return Err(Error::denied(
                "a client's document is fetched only from a public address",
            ));
        }
    }

    let http = builder.build().map_err(Error::Client)?;
    let unreachable = |error: reqwest::Error| {
        Error::invalid("the client's document could not be fetched").with_source(error)
    };
    let reply = http
        .get(url.clone())
        .header(ACCEPT, "application/json")
        .send()
        .await
        .map_err(unreachable)?;
    if reply.status() != StatusCode::OK {
        return Err(Error::invalid(format!(
            "the client's document answered {}",
            reply.status()
        )));
    }

    let bytes = limited(reply, MAX_DOCUMENT_BYTES)
        .await
        .map_err(unreachable)?
        .ok_or_else(|| {
            Error::invalid(format!(
                "a client's document has at most {MAX_DOCUMENT_BYTES} bytes"
            ))
        })?;
    let document: Document = serde_json::from_slice(&bytes).map_err(|error| {
        Error::invalid("the client's document does not parse").with_source(error)
    })?;
    if document.client_id != client_id {
        return Err(Error::invalid(format!(
            "the document at {client_id} names the client {}",
            document.client_id
        )));
    }
    Ok(document)
}

// Whether a client ID is the URL of a metadata document: HTTPS, with a path,
// and without credentials, a fragment, or dot segments.
pub fn is_document_url(client_id: &str) -> bool {
    document_url(client_id).is_ok()
}

fn document_url(client_id: &str) -> Result<Url> {
    let invalid = || Error::invalid(format!("{client_id} is not the URL of a client's document"));
    let url = Url::parse(client_id).map_err(|error| invalid().with_source(error))?;
    // The parser resolves dot segments, so they are looked for in the text.
    let dotted = client_id
        .split_once("://")
        .map_or("", |(_, rest)| rest)
        .split('/')
        .skip(1)
        .any(|segment| segment == "." || segment == "..");
    let usable = url.scheme() == "https"
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && url.path() != "/"
        && !dotted;
    if !usable {
        return Err(invalid());
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use capsid_core::Category;

    use super::*;

    #[test]
    fn test_a_client_id_is_a_document_url_only_with_https_and_a_path() {
        for (client_id, expected) in [
            ("https://claude.ai/oauth/claude-code-client-metadata", true),
            ("https://client.example/metadata.json?v=1", true),
            ("http://client.example/metadata.json", false),
            ("https://client.example/", false),
            ("https://client.example", false),
            ("https://user@client.example/metadata.json", false),
            ("https://client.example/metadata.json#x", false),
            ("https://client.example/a/../metadata.json", false),
            ("capsid", false),
        ] {
            assert_eq!(is_document_url(client_id), expected, "{client_id}");
        }
    }

    #[tokio::test]
    async fn test_a_document_at_an_address_that_is_not_allowed_is_not_fetched() {
        for client_id in [
            "https://127.0.0.1/metadata.json",
            "https://localhost/metadata.json",
        ] {
            let refused = fetch_document(client_id, |_| false).await;
            assert!(
                matches!(&refused, Err(error) if error.category() == Category::PermissionDenied),
                "{client_id}"
            );
        }
    }
}
