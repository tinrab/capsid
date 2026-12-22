use capsid_core::units::{DAY_MS, HOUR_MS, MINUTE_MS};
use serde::{Deserialize, Serialize};
use url::{Position, Url};

use crate::{OidcId, ProjectId, api::route, time::UnixMillis};

// The client `capsid login --url` signs in as, through a loopback redirect
// on a port of its own choosing.
pub const CLI_CLIENT: &str = "capsid";

pub const CLI_CALLBACK_PATH: &str = "/callback";

pub const CLI_REDIRECT: &str = "http://127.0.0.1/callback";

// The client an edge sends a browser to sign in as, on a route for people:
// once the person signed in, the API sends the browser back to the route
// with a ticket for a pass, as `capsid open` does.
pub const EDGE_CLIENT: &str = "edge";

// The only scope: what a grant may do comes from the person's roles.
pub const SCOPE: &str = "capsid";

// The response type, grant types, and PKCE method the server takes, and the
// authentication of a client without a secret, the only kind it serves.
pub const CODE: &str = "code";

pub const AUTHORIZATION_CODE: &str = "authorization_code";

pub const REFRESH_TOKEN: &str = "refresh_token";

pub const S256: &str = "S256";

pub const PUBLIC_CLIENT: &str = "none";

pub const ACCESS_TTL_MS: u64 = HOUR_MS;

pub const CODE_TTL_MS: u64 = MINUTE_MS;

// How long a person has to sign in at the provider and allow the client.
pub const REQUEST_TTL_MS: u64 = 10 * MINUTE_MS;

// Sign-ins in browsers that wait for their people, and those from one
// address.
pub const MAX_REQUESTS: u64 = 1024;

pub const MAX_REQUESTS_PER_ADDRESS: u64 = 16;

// Registered clients, and how long one lasts unused.
pub const MAX_REGISTRATIONS: u64 = 1024;

pub const REGISTRATION_TTL_MS: u64 = 30 * DAY_MS;

// RFC 8414.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ServerMetadata {
    pub issuer: String,

    pub authorization_endpoint: String,

    pub token_endpoint: String,

    pub revocation_endpoint: String,

    pub registration_endpoint: String,

    pub response_types_supported: Vec<String>,

    pub grant_types_supported: Vec<String>,

    pub code_challenge_methods_supported: Vec<String>,

    pub token_endpoint_auth_methods_supported: Vec<String>,

    pub scopes_supported: Vec<String>,

    pub client_id_metadata_document_supported: bool,

    pub authorization_response_iss_parameter_supported: bool,
}

impl ServerMetadata {
    pub fn of(issuer: &str) -> Self {
        let at = |path: &str| format!("{issuer}{path}");
        let strings = |values: &[&str]| values.iter().map(|value| (*value).to_owned()).collect();
        Self {
            issuer: issuer.to_owned(),
            authorization_endpoint: at(route::OAUTH_AUTHORIZE),
            token_endpoint: at(route::OAUTH_TOKEN),
            revocation_endpoint: at(route::OAUTH_REVOKE),
            registration_endpoint: at(route::OAUTH_REGISTER),
            response_types_supported: strings(&[CODE]),
            grant_types_supported: strings(&[AUTHORIZATION_CODE, REFRESH_TOKEN]),
            code_challenge_methods_supported: strings(&[S256]),
            token_endpoint_auth_methods_supported: strings(&[PUBLIC_CLIENT]),
            scopes_supported: strings(&[SCOPE]),
            client_id_metadata_document_supported: true,
            authorization_response_iss_parameter_supported: true,
        }
    }
}

// RFC 9728.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ResourceMetadata {
    pub resource: String,

    pub authorization_servers: Vec<String>,

    pub scopes_supported: Vec<String>,

    pub bearer_methods_supported: Vec<String>,
}

// What a client registers, RFC 7591; Capsid keeps the redirect URIs and the
// name, and takes only public clients.
// no-slop-allow: require-deny-unknown-fields -- the client writes it, and RFC 7591 lets it say more
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Registration {
    pub redirect_uris: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_endpoint_auth_method: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grant_types: Vec<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub response_types: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Registered {
    pub client_id: String,

    pub client_id_issued_at: u64,

    pub client_name: String,

    pub redirect_uris: Vec<String>,

    pub token_endpoint_auth_method: String,

    pub grant_types: Vec<String>,

    pub response_types: Vec<String>,
}

// A client of a grant: one that registered, one whose ID is the URL of its
// metadata document, or the CLI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Client {
    pub id: String,

    pub name: String,

    pub redirect_uris: Vec<String>,
}

// The reply of the token endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TokenReply {
    pub access_token: String,

    pub token_type: String,

    pub expires_in: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,

    pub scope: String,
}

// An OAuth error, RFC 6749 §5.2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Refusal {
    pub error: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_description: Option<String>,
}

// A sign-in in a browser, from the client's request until the client
// redeems its code, which the store keeps by the SHA-256 of its handle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authorization {
    pub client: Client,

    pub redirect_uri: String,

    // The client's, passed back unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,

    pub code_challenge: String,

    pub resource: String,

    // The API's URL at the edge, which the client reached.
    pub issuer: String,

    // The project the resource names, whose providers the person may also
    // sign in through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    // The SHA-256 of the cookie that ties the sign-in to the browser that
    // began it.
    pub browser: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<Upstream>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub person: Option<Approved>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer: Option<String>,

    pub expires_at: UnixMillis,
}

// The sign-in at the provider the person picked: the nonce its ID token
// names, and the PKCE verifier of its code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Upstream {
    pub provider: OidcId,

    pub nonce: String,

    pub verifier: String,
}

// The person the provider vouched for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approved {
    pub provider: OidcId,

    pub name: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,
}

// A client's grant, which a session records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub client: String,

    pub client_name: String,

    pub resource: String,
}

// Whether a redirect URI is one of `registered`: the same text, or the same
// loopback address and path on another port (RFC 8252 §7.3).
pub fn redirects_to(registered: &[String], redirect_uri: &str) -> bool {
    registered.iter().any(|known| {
        known == redirect_uri
            || loopback(known).is_some_and(|known| loopback(redirect_uri) == Some(known))
    })
}

// A loopback redirect without its port: the host, and the path with its
// query. One with a user or a fragment is not a loopback redirect.
fn loopback(uri: &str) -> Option<(String, String)> {
    let url = Url::parse(uri).ok()?;
    let host = url.host_str()?;
    let plain = url.scheme() == "http"
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none();
    (plain && matches!(host, "localhost" | "127.0.0.1" | "[::1]"))
        .then(|| (host.to_owned(), url[Position::BeforePath..].to_owned()))
}

// Whether a resource a client asked for is the API at `origin`, or a path of
// it such as /v1/mcp.
pub fn serves(origin: &str, resource: &str) -> bool {
    resource
        .strip_prefix(origin)
        .is_some_and(|path| path.is_empty() || path.starts_with('/'))
}

pub fn is_loopback(uri: &str) -> bool {
    loopback(uri).is_some()
}

// Whether every redirect of a client leads to the machine of the person who
// allows it, which any program there can listen on.
pub fn only_loopback(registered: &[String]) -> bool {
    registered.iter().all(|uri| is_loopback(uri))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_loopback_redirect_matches_on_any_port_and_others_exactly() {
        let registered = vec![
            "http://localhost/callback".to_owned(),
            "https://claude.ai/api/mcp/auth_callback".to_owned(),
        ];
        for (uri, expected) in [
            ("http://localhost:53682/callback", true),
            ("http://localhost/callback", true),
            ("http://localhost:53682/other", false),
            ("http://127.0.0.1:53682/callback", false),
            ("https://claude.ai/api/mcp/auth_callback", true),
            ("https://claude.ai/api/mcp/auth_callback/", false),
            ("https://claude.ai:8443/api/mcp/auth_callback", false),
            ("http://localhost.evil.example/callback", false),
            ("http://localhost:1@evil.example/callback", false),
            ("http://localhost@evil.example/callback", false),
            ("http://localhost:53682/callback#x", false),
        ] {
            assert_eq!(redirects_to(&registered, uri), expected, "{uri}");
        }

        let v6 = vec!["http://[::1]/cb".to_owned()];
        assert!(redirects_to(&v6, "http://[::1]:4000/cb"));
        assert!(only_loopback(&v6));
        assert!(!only_loopback(&registered));
    }
}
