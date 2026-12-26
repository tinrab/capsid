use capsid_host::secret::Value;
use capsid_model::api::valid_credential;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use zeroize::Zeroizing;

use crate::{
    access::BrokerRoute,
    error::{Error, Result},
    grants::MAX_CREDENTIAL_BYTES,
};

pub(crate) fn inject(
    headers: &mut HeaderMap,
    route: &BrokerRoute,
    credential: Value,
) -> Result<()> {
    let bytes = credential.expose();
    if bytes.len() > MAX_CREDENTIAL_BYTES || !valid_credential(bytes) {
        return Err(Error::denied("invalid broker credential"));
    }

    let mut joined = Zeroizing::new(Vec::with_capacity(
        route.credential_prefix.len() + bytes.len(),
    ));
    joined.extend_from_slice(route.credential_prefix.as_bytes());
    joined.extend_from_slice(bytes);
    let mut value = HeaderValue::from_bytes(&joined)
        .map_err(|error| Error::internal("invalid broker credential header").with_source(error))?;
    value.set_sensitive(true);
    let name = HeaderName::from_bytes(route.credential_header.as_bytes())
        .map_err(|error| Error::internal("invalid broker credential mapping").with_source(error))?;
    headers.insert(name, value);
    Ok(())
}

pub(crate) fn response_headers(headers: &HeaderMap, route: &BrokerRoute) -> HeaderMap {
    // Never return reflected credentials, account cookies, routing fields, or
    // authentication challenges from the credential consumer to the guest.
    // A route's own list was validated against those when it was published.
    let mut selected = HeaderMap::new();
    let extra = route
        .response_headers
        .iter()
        .filter_map(|name| HeaderName::from_bytes(name.as_bytes()).ok());
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_ENCODING,
        header::CACHE_CONTROL,
        header::RETRY_AFTER,
    ]
    .into_iter()
    .chain(extra)
    {
        // A route may list one of the fixed names, which is there already.
        if selected.contains_key(&name) {
            continue;
        }

        for value in headers.get_all(&name) {
            selected.append(name.clone(), value.clone());
        }
    }
    selected
}
