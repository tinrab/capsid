use std::sync::Arc;

use reqwest::redirect;
use tokio::sync::Semaphore;

use crate::{error::Result, guest::Api};

// The HTTP clients of one executor, so their connections live on its event
// loop: one follows redirects, one returns them to the script, and one
// reaches the guest API on loopback, for the buckets in `env`.
#[derive(Clone)]
pub(crate) struct Clients {
    follow: reqwest::Client,

    manual: reqwest::Client,

    guest: reqwest::Client,

    pub(crate) api: Api,
}

// A client with the places its requests take, if they share any.
pub(crate) struct Client {
    pub(crate) http: reqwest::Client,

    pub(crate) places: Option<Arc<Semaphore>>,
}

impl Clients {
    pub(crate) fn create(api: Api) -> Result<Self> {
        let roots = roots();
        Ok(Self {
            follow: builder(&roots).build()?,
            manual: builder(&roots).redirect(redirect::Policy::none()).build()?,
            guest: reqwest::Client::builder()
                .no_proxy()
                .tls_certs_only([])
                .redirect(redirect::Policy::none())
                .build()?,
            api,
        })
    }

    pub(crate) fn client(&self, follow_redirects: bool) -> Client {
        let http = if follow_redirects {
            &self.follow
        } else {
            &self.manual
        };
        Client {
            http: http.clone(),
            places: None,
        }
    }

    pub(crate) fn guest(&self) -> Client {
        Client {
            http: self.guest.clone(),
            places: Some(Arc::clone(&self.api.places)),
        }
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

// Nothing in the environment sends a script's requests through a proxy.
fn builder(roots: &[reqwest::Certificate]) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only(roots.iter().cloned())
}
