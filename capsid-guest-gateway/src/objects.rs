// How a read of a bucket's object answers over HTTP, from the API and from the
// guest gateway.

use std::ops;

use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::bucket::{Conditions, Object, Range, Read};

pub struct Answer {
    pub status: StatusCode,

    pub headers: HeaderMap,

    // The part of the object to send; none when the reader has it already.
    pub part: Option<ops::Range<u64>>,
}

// The object, or the range the request names, its metadata in headers under
// `prefix`.
pub fn answer(
    object: &Object,
    request: &HeaderMap,
    conditions: &Conditions,
    prefix: &str,
) -> Result<Answer> {
    let mut headers = described(object, prefix)?;
    if conditions.admit_read(object)? == Read::NotModified {
        return Ok(Answer {
            status: StatusCode::NOT_MODIFIED,
            headers,
            part: None,
        });
    }

    let range = net::header::<String>(request, header::RANGE, "range")?
        .map(|text| Range::parse(&text))
        .transpose()?
        .flatten();
    let (start, length) = match &range {
        Some(range) => range.within(object.bytes)?,
        None => (0, object.bytes),
    };
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    let status = if range.is_some() {
        let end = start + length.saturating_sub(1);
        let content_range = format!("bytes {start}-{end}/{}", object.bytes);
        headers.insert(header::CONTENT_RANGE, header_value(&content_range)?);
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    Ok(Answer {
        status,
        headers,
        part: Some(start..start + length),
    })
}

fn described(object: &Object, prefix: &str) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, header_value(&object.content_type)?);
    headers.insert(header::ETAG, header_value(&object.etag())?);
    headers.insert(
        header::LAST_MODIFIED,
        header_value(&object.written_at.http_date())?,
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    for (name, text) in &object.metadata {
        let name = HeaderName::try_from(format!("{prefix}{name}"))
            .map_err(|error| Error::invalid("a metadata name is not valid").with_source(error))?;
        headers.insert(name, header_value(text)?);
    }
    Ok(headers)
}

pub(crate) fn header_value(text: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(text)
        .map_err(|error| Error::invalid("a header value is not valid").with_source(error))
}

// The conditions in a request's headers; an ETag that the query expects goes
// before `If-Match`.
pub fn conditions(headers: &HeaderMap, if_match: Option<&str>) -> Result<Conditions> {
    let text = |name| net::header::<String>(headers, name, "condition");
    let if_match = match if_match {
        Some(value) => Some(value.to_owned()),
        None => text(header::IF_MATCH)?,
    };
    Ok(Conditions::parse(
        if_match.as_deref(),
        text(header::IF_NONE_MATCH)?.as_deref(),
    )?)
}
