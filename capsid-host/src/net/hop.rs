use hyper::header::{self, HeaderMap, HeaderName};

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
        && headers
            .get(header::CONNECTION)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
            })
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
    use hyper::header::HeaderValue;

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
}
