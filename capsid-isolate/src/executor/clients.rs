use std::env;

use capsid_protocol::network::BROKER_URL;
use reqwest::redirect;

use crate::error::Result;

// The HTTP clients of one executor, so their connections live on its event
// loop: one follows redirects, one returns them to the script, and one
// reaches the guest API on loopback, without the proxy, for the buckets in
// `env`.
#[derive(Clone)]
pub(crate) struct Clients {
    follow: reqwest::Client,

    manual: reqwest::Client,

    guest: reqwest::Client,
}

impl Clients {
    pub(crate) fn create() -> Result<Self> {
        let roots = roots();
        Ok(Self {
            follow: builder(&roots)?.build()?,
            manual: builder(&roots)?
                .redirect(redirect::Policy::none())
                .build()?,
            guest: reqwest::Client::builder()
                .no_proxy()
                .tls_certs_only([])
                .redirect(redirect::Policy::none())
                .build()?,
        })
    }

    pub(crate) fn client(&self, follow_redirects: bool) -> reqwest::Client {
        if follow_redirects {
            self.follow.clone()
        } else {
            self.manual.clone()
        }
    }

    pub(crate) fn guest(&self) -> reqwest::Client {
        self.guest.clone()
    }
}

// The image's CA bundle, or the Mozilla roots built into the program when the
// image has none, as the image Capsid provides for script hosts doesn't.
fn roots() -> Vec<reqwest::Certificate> {
    let native = rustls_native_certs::load_native_certs().certs;
    let certificates = if native.is_empty() {
        webpki_root_certs::TLS_SERVER_ROOT_CERTS
    } else {
        native.as_slice()
    };
    certificates
        .iter()
        .filter_map(|certificate| reqwest::Certificate::from_der(certificate).ok())
        .collect()
}

// The broker listens on the egress proxy's own address, which is reached
// directly rather than through the proxy, so its host joins `NO_PROXY`.
fn builder(roots: &[reqwest::Certificate]) -> Result<reqwest::ClientBuilder> {
    let builder = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only(roots.iter().cloned());
    let Ok(proxy) = env::var("HTTP_PROXY") else {
        return Ok(builder);
    };

    let mut bypass = env::var("NO_PROXY").unwrap_or_default();
    let broker = env::var(BROKER_URL).ok();
    if let Some(host) = broker
        .as_deref()
        .and_then(|value| url::Url::parse(value).ok())
        .and_then(|value| value.host_str().map(str::to_owned))
    {
        bypass.push(',');
        bypass.push_str(&host);
    }

    let proxy = reqwest::Proxy::all(proxy)?.no_proxy(reqwest::NoProxy::from_string(&bypass));
    Ok(builder.proxy(proxy))
}
