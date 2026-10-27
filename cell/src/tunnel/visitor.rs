//! Route-local browser sessions. Session authority never reaches the upstream.

use super::{Status, digest, now, token, transport};
use aws_lc_rs::hmac;
use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, Request, Response, StatusCode, header},
};
use hyper::body::Incoming;

const COOKIE: &str = "cell_tunnel_session";
const SECURE_COOKIE: &str = "__Host-cell-tunnel-session";
const TTL: u64 = 3600;
pub(super) const LOGIN: &str = "/_cell/tunnel/login";

pub(super) fn authorized(headers: &HeaderMap, hash: &str, secure: bool) -> bool {
    if headers
        .get("x-cell-tunnel-access")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| digest(value) == hash)
    {
        return true;
    }
    let name = if secure { SECURE_COOKIE } else { COOKIE };
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|part| part.trim().split_once('='))
        .any(|(key, value)| key == name && valid_session(value, hash))
}

fn valid_session(value: &str, hash: &str) -> bool {
    if value.len() > 256 {
        return false;
    }
    let Some((payload, signature)) = value.rsplit_once('.') else {
        return false;
    };
    let Some((expires, _nonce)) = payload.split_once('.') else {
        return false;
    };
    let Ok(expires) = expires.parse::<u64>() else {
        return false;
    };
    let Ok(current) = now() else {
        return false;
    };
    if expires <= current || expires > current + TTL {
        return false;
    }
    let Ok(bytes) = decode_hex(signature) else {
        return false;
    };
    hmac::verify(
        &hmac::Key::new(hmac::HMAC_SHA256, hash.as_bytes()),
        payload.as_bytes(),
        &bytes,
    )
    .is_ok()
}

pub(super) async fn login(
    request: Request<Incoming>,
    route: &Status,
    hash: &str,
    secure: bool,
) -> Response<Body> {
    if request.method() != "POST" {
        return challenge();
    }
    if request
        .headers()
        .get(header::ORIGIN)
        .is_some_and(|origin| origin.as_bytes() != route.endpoint.as_bytes())
        || request
            .headers()
            .get("sec-fetch-site")
            .is_some_and(|value| value == "cross-site")
    {
        return response(StatusCode::FORBIDDEN, "login origin rejected");
    }
    if !request
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value == "application/x-www-form-urlencoded")
    {
        return response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "login requires form encoding",
        );
    }
    let Ok(body) = transport::body(request.into_body()).await else {
        return response(StatusCode::BAD_REQUEST, "invalid login form");
    };
    let access = url::form_urlencoded::parse(&body)
        .find(|(key, _)| key == "access")
        .map(|(_, value)| value.into_owned());
    if !access.is_some_and(|access| digest(&access) == hash) {
        return challenge();
    }
    let cookie = (|| {
        let payload = format!("{}.{}", now()? + TTL, token()?);
        let signature = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, hash.as_bytes()),
            payload.as_bytes(),
        );
        let signature: String = signature
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let name = if secure { SECURE_COOKIE } else { COOKIE };
        let secure = if secure { "; Secure" } else { "" };
        HeaderValue::from_str(&format!(
            "{name}={payload}.{signature}; Path=/; HttpOnly; SameSite=Strict; Max-Age={TTL}{secure}"
        ))
        .map_err(std::io::Error::other)
    })();
    let Ok(cookie) = cookie else {
        return response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not create visitor session",
        );
    };
    let mut result = response(StatusCode::SEE_OTHER, "signed in");
    result.headers_mut().insert(header::SET_COOKIE, cookie);
    result
        .headers_mut()
        .insert(header::LOCATION, HeaderValue::from_static("/"));
    result
}

pub(super) fn challenge() -> Response<Body> {
    let mut result = response(
        StatusCode::UNAUTHORIZED,
        "<!doctype html><meta charset=utf-8><title>Private Cell tunnel</title><h1>Private Cell tunnel</h1><form method=post action=/_cell/tunnel/login><label>Access credential <input name=access type=password autocomplete=current-password required></label><button>Sign in</button></form>",
    );
    result.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    result.headers_mut().insert(
        "content-security-policy",
        HeaderValue::from_static("default-src 'none'; form-action 'self'; frame-ancestors 'none'"),
    );
    result
}

pub(super) fn strip_request(headers: &mut HeaderMap) {
    headers.remove("x-cell-tunnel-access");
    let cookies = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter(|part| !reserved_cookie(part.trim()))
        .map(str::trim)
        .collect::<Vec<_>>()
        .join("; ");
    headers.remove(header::COOKIE);
    if !cookies.is_empty()
        && let Ok(value) = HeaderValue::from_str(&cookies)
    {
        headers.insert(header::COOKIE, value);
    }
}

pub(super) fn strip_response(headers: &mut HeaderMap) {
    let cookies: Vec<_> = headers
        .get_all(header::SET_COOKIE)
        .iter()
        .filter(|value| value.to_str().is_ok_and(|value| !reserved_cookie(value)))
        .cloned()
        .collect();
    headers.remove(header::SET_COOKIE);
    for value in cookies {
        headers.append(header::SET_COOKIE, value);
    }
}
fn reserved_cookie(value: &str) -> bool {
    value
        .split_once('=')
        .is_some_and(|(name, _)| matches!(name.trim(), COOKIE | SECURE_COOKIE))
}

pub(super) fn response(status: StatusCode, message: impl Into<Body>) -> Response<Body> {
    let mut result = Response::new(message.into());
    *result.status_mut() = status;
    result
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    result
        .headers_mut()
        .insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    result
}
fn decode_hex(value: &str) -> Result<Vec<u8>, ()> {
    if value.len() != 64 {
        return Err(());
    }
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let text = std::str::from_utf8(pair).map_err(|_| ())?;
            u8::from_str_radix(text, 16).map_err(|_| ())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_session_cookies_do_not_reach_or_come_from_application() -> std::io::Result<()> {
        let mut headers = HeaderMap::new();
        headers.append(
            header::COOKIE,
            HeaderValue::from_static("a=1; cell_tunnel_session=secret"),
        );
        headers.append(
            header::COOKIE,
            HeaderValue::from_static("__Host-cell-tunnel-session=secret; b=2"),
        );
        headers.insert("x-cell-tunnel-access", HeaderValue::from_static("secret"));
        strip_request(&mut headers);
        assert_eq!(
            headers.get(header::COOKIE),
            Some(&HeaderValue::from_static("a=1; b=2"))
        );
        assert!(!headers.contains_key("x-cell-tunnel-access"));
        headers.append(
            header::SET_COOKIE,
            HeaderValue::from_static("application=yes; Secure"),
        );
        headers.append(
            header::SET_COOKIE,
            HeaderValue::from_static("__Host-cell-tunnel-session=attacker; Path=/; Secure"),
        );
        strip_response(&mut headers);
        assert_eq!(headers.get_all(header::SET_COOKIE).iter().count(), 1);
        Ok(())
    }

    #[test]
    fn sessions_require_valid_signature_and_unexpired_route_key() -> std::io::Result<()> {
        let payload = format!("{}.nonce", now()? + 60);
        let key = digest("visitor-secret");
        let signature = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, key.as_bytes()),
            payload.as_bytes(),
        );
        let signature: String = signature
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let session = format!("{payload}.{signature}");
        assert!(valid_session(&session, &key));
        assert!(!valid_session(&session, &digest("another-route")));
        assert!(!valid_session(&format!("0.nonce.{signature}"), &key));
        assert!(!valid_session(&format!("{session}a"), &key));
        Ok(())
    }
}
