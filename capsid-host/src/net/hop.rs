use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};

use crate::error::{Error, Result};

const MAX_NOMINATED: usize = 64;

// `Trailer` announces trailer fields end to end, so it is not among them.
const HOP_BY_HOP: [&str; 6] = [
    "connection",
    "proxy-connection",
    "keep-alive",
    "te",
    "transfer-encoding",
    "upgrade",
];

// Fields that a `Connection` header may never nominate for removal, since
// removing them would change how the message is framed or routed.
const FRAMING: [&str; 5] = [
    "host",
    "content-length",
    "transfer-encoding",
    "trailer",
    "upgrade",
];

pub fn requests_upgrade(headers: &HeaderMap, protocol: &str) -> bool {
    headers
        .get(header::UPGRADE)
        .is_some_and(|value| value == protocol)
        && nominations(headers).any(names_upgrade)
}

// Removes an upgrade from the headers and returns its protocol, so that `strip`
// accepts the rest and the next hop can ask for the upgrade itself.
pub fn take_upgrade(headers: &mut HeaderMap) -> Option<HeaderValue> {
    if !nominations(headers).any(names_upgrade) {
        return None;
    }

    let protocol = headers.remove(header::UPGRADE)?;
    let rest = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| {
            let Ok(text) = value.to_str() else {
                // For `strip` to reject.
                return Some(value.clone());
            };
            let others: Vec<_> = text
                .split(',')
                .filter(|name| !names_upgrade(name))
                .collect();
            (!others.is_empty())
                .then(|| HeaderValue::from_str(&others.join(",")).ok())
                .flatten()
        })
        .collect::<Vec<_>>();
    headers.remove(header::CONNECTION);
    for value in rest {
        headers.append(header::CONNECTION, value);
    }
    Some(protocol)
}

fn nominations(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
}

fn names_upgrade(name: &str) -> bool {
    name.trim().eq_ignore_ascii_case("upgrade")
}

pub fn is_hop_by_hop(name: &str) -> bool {
    HOP_BY_HOP.contains(&name)
}

fn invalid_nomination() -> Error {
    Error::invalid("invalid Connection header nomination")
}

// Removes the hop-by-hop fields and every field that `Connection` nominates.
// A nomination that cannot be parsed or that names a framing field is
// ambiguous, so the message is rejected rather than forwarded.
pub fn strip(headers: &mut HeaderMap) -> Result<()> {
    let mut nominated = Vec::new();
    for value in headers.get_all(header::CONNECTION) {
        for name in value.to_str().map_err(|_| invalid_nomination())?.split(',') {
            if nominated.len() >= MAX_NOMINATED {
                return Err(invalid_nomination());
            }

            let name: HeaderName = name.trim().parse().map_err(|_| invalid_nomination())?;
            if FRAMING.contains(&name.as_str()) {
                return Err(invalid_nomination());
            }

            nominated.push(name);
        }
    }

    for name in nominated {
        headers.remove(name);
    }

    for name in HOP_BY_HOP {
        headers.remove(name);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_strip_removes_nominated_fields_and_rejects_framing_nominations() -> Result {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("x-trace, keep-alive"),
        );
        headers.insert("x-trace", HeaderValue::from_static("1"));
        headers.insert("keep-alive", HeaderValue::from_static("timeout=5"));
        headers.insert(header::ACCEPT, HeaderValue::from_static("*/*"));
        strip(&mut headers)?;
        assert_eq!(headers.len(), 1);
        assert!(headers.contains_key(header::ACCEPT));
        let mut framing = HeaderMap::new();
        framing.insert(
            header::CONNECTION,
            HeaderValue::from_static("content-length"),
        );
        assert!(strip(&mut framing).is_err());
        Ok(())
    }

    #[test]
    fn test_an_upgrade_is_taken_only_when_connection_nominates_it() -> Result {
        let mut headers = HeaderMap::new();
        headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        assert!(take_upgrade(&mut headers).is_none());
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("x-trace, Upgrade"),
        );
        headers.insert("x-trace", HeaderValue::from_static("1"));
        assert!(strip(&mut headers.clone()).is_err());
        assert_eq!(
            take_upgrade(&mut headers),
            Some(HeaderValue::from_static("websocket"))
        );
        strip(&mut headers)?;
        assert!(headers.is_empty());
        Ok(())
    }
}
