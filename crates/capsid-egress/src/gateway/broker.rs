use capsid_host::secret::Value;
use capsid_model::api::valid_credential;
use hyper::header::{HeaderMap, HeaderValue};
use zeroize::Zeroizing;

use crate::{
    access::BrokerRoute,
    error::{Error, Result},
    grants::MAX_CREDENTIAL_BYTES,
};

// What a route returns of an answer, whatever else it lists.
const RETURNED: [&str; 5] = [
    "content-type",
    "content-length",
    "content-encoding",
    "cache-control",
    "retry-after",
];

pub(crate) fn inject(
    headers: &mut HeaderMap,
    route: &BrokerRoute,
    credential: Value,
) -> Result<()> {
    let bytes = credential.expose();
    if bytes.len() > MAX_CREDENTIAL_BYTES || !valid_credential(bytes) {
        return Err(Error::denied("invalid broker credential"));
    }

    let prefix = route.prefix().as_bytes();
    let mut joined = Zeroizing::new(Vec::with_capacity(prefix.len() + bytes.len()));
    joined.extend_from_slice(prefix);
    joined.extend_from_slice(bytes);
    let mut value = HeaderValue::from_bytes(&joined)
        .map_err(|error| Error::internal("invalid broker credential header").with_source(error))?;
    value.set_sensitive(true);
    headers.insert(route.credential_header.as_str(), value);
    Ok(())
}

// Never returns reflected credentials, account cookies, routing fields, or
// authentication challenges from the API to the guest.
pub(crate) fn response_headers(headers: &HeaderMap, route: &BrokerRoute) -> HeaderMap {
    headers
        .iter()
        .filter(|(name, _)| RETURNED.contains(&name.as_str()) || route.returns(name.as_str()))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}
