use capsid_core::{ErrorReport as _, diagnostic};
use capsid_host::net::body;
use capsid_identity::workload::verify_pass;
use capsid_model::{
    access::Principal,
    api::route,
    edge::{
        Destination, Table, TableRoute,
        passes::{Entered, TICKET_PARAMETER},
    },
    oauth::EDGE_CLIENT,
    time::UnixMillis,
};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    header::{self, HeaderValue},
};
use percent_encoding::{CONTROLS, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::{body::ResponseBody, callers::Caller, refusal::Refusal, upstream::Upstream};

const SECURE_COOKIE: &str = "__Host-capsid";

// Browsers keep no secure cookie from an edge without TLS.
const PLAIN_COOKIE: &str = "capsid";

const MAX_TICKET_BYTES: usize = 128;

const POLICY: HeaderValue =
    HeaderValue::from_static("default-src 'none'; style-src 'unsafe-inline'");

// The address a browser has for the edge.
#[derive(Clone, Copy)]
pub(crate) struct Origin<'a> {
    pub secure: bool,

    // The host, with the port if it isn't the usual one.
    pub authority: &'a str,
}

impl Origin<'_> {
    fn cookie(self) -> &'static str {
        if self.secure {
            SECURE_COOKIE
        } else {
            PLAIN_COOKIE
        }
    }

    pub(crate) fn url(self) -> String {
        let scheme = if self.secure { "https" } else { "http" };
        format!("{scheme}://{}", self.authority.to_ascii_lowercase())
    }
}

// Takes the pass out of a request's cookies, so that no replica ever sees it.
pub(crate) fn take_pass(headers: &mut HeaderMap, origin: Origin<'_>) -> Option<String> {
    let value = |pair: &[u8]| -> Option<Vec<u8>> {
        let rest = pair.strip_prefix(origin.cookie().as_bytes())?;
        Some(rest.strip_prefix(b"=")?.to_vec())
    };
    let pairs = |cookies: &HeaderValue| -> Vec<Vec<u8>> {
        cookies
            .as_bytes()
            .split(|byte| *byte == b';')
            .map(|pair| pair.trim_ascii().to_vec())
            .collect()
    };
    let cookies: Vec<HeaderValue> = headers.get_all(header::COOKIE).iter().cloned().collect();
    let pass = cookies
        .iter()
        .flat_map(pairs)
        .find_map(|pair| value(&pair))?;
    headers.remove(header::COOKIE);
    for cookies in &cookies {
        let mut kept = pairs(cookies);
        kept.retain(|pair| value(pair).is_none());
        if let Ok(kept) = HeaderValue::from_bytes(&kept.join(&b"; "[..]))
            && !kept.is_empty()
        {
            headers.append(header::COOKIE, kept);
        }
    }
    String::from_utf8(pass).ok()
}

// The person a pass names, if it opens the route.
pub(crate) fn caller(
    table: &Table,
    route: &TableRoute,
    pass: &str,
    now: UnixMillis,
) -> Option<Caller> {
    let claims = verify_pass(pass, &table.identity, now).ok()?;
    let opens = claims.project == route.project
        && claims.aud == route.host
        && !table.withdrawn.contains(&claims.jti);
    opens.then(|| Caller {
        header: named(&claims.principal),
        principal: claims.principal,
    })
}

fn named(principal: &Principal) -> String {
    let (kind, name) = match principal {
        Principal::Person { name, .. } => ("person", name.clone()),
        Principal::Token { name, .. } => ("token", name.clone()),
        principal => ("person", principal.to_string()),
    };
    format!("{kind}={}", utf8_percent_encode(&name, CONTROLS))
}

// A browser sends the pass with a request that a page of another host makes,
// since two hosts below one domain are one site to it. Such a page can't read
// the answer, but it could change something or open a WebSocket.
pub(crate) fn check_origin<B>(request: &Request<B>, origin: Origin<'_>) -> Result<(), Refusal> {
    let reads = matches!(*request.method(), Method::GET | Method::HEAD)
        && !request.headers().contains_key(header::UPGRADE);
    let own = origin.url();
    let foreign = request
        .headers()
        .get_all(header::ORIGIN)
        .iter()
        .any(|from| from.as_bytes() != own.as_bytes());
    if foreign && !reads {
        return Err(Refusal::Origin);
    }
    Ok(())
}

// Whether a person looks at the answer, rather than a program.
pub(crate) fn browses<B>(request: &Request<B>) -> bool {
    request.method() == Method::GET
        && request
            .headers()
            .get(header::ACCEPT)
            .is_some_and(|accept| accept.as_bytes().starts_with(b"text/html"))
}

// Changes a ticket for a pass, which the browser keeps as a cookie.
pub(crate) async fn enter<B>(
    upstream: &dyn Upstream,
    host: &str,
    origin: Origin<'_>,
    request: &Request<B>,
) -> Result<Response<ResponseBody>, Refusal> {
    if request.method() != Method::GET {
        return Err(Refusal::NoRoute);
    }

    let query = request.uri().query().unwrap_or_default();
    let ticket = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(name, _)| *name == TICKET_PARAMETER)
        .map(|(_, ticket)| ticket)
        .filter(|ticket| ticket.len() <= MAX_TICKET_BYTES);
    let entered = match ticket {
        Some(ticket) => upstream
            .enter(host.to_owned(), ticket.to_owned())
            .await
            .map_err(|error| {
                diagnostic::warning!("a ticket for {host} wasn't checked: {}", error.report());
                Refusal::Unavailable
            })?,
        None => None,
    };
    let Some(entered) = entered else {
        let url = format!("{}/", origin.url());
        return Ok(page(
            StatusCode::FORBIDDEN,
            "This link no longer works",
            "A link works once, and for a minute. Get another one with:",
            Some(&url),
        ));
    };
    welcome(&entered, origin)
}

fn welcome(entered: &Entered, origin: Origin<'_>) -> Result<Response<ResponseBody>, Refusal> {
    let left = entered.expires_at.duration_since(UnixMillis::now());
    let secure = if origin.secure { "; Secure" } else { "" };
    let cookie = format!(
        "{}={}; Path=/; Max-Age={}; HttpOnly; SameSite=Lax{secure}",
        origin.cookie(),
        entered.pass,
        left.as_secs()
    );
    let mut response = answer(StatusCode::SEE_OTHER, String::new());
    let value = |text: &str| HeaderValue::from_str(text).map_err(Refusal::failed);
    let headers = response.headers_mut();
    headers.insert(header::SET_COOKIE, value(&cookie)?);
    headers.insert(header::LOCATION, value(&entered.path)?);
    Ok(response)
}

// What a browser without a pass gets: with a route to the API, the API's
// sign-in, which comes back with a ticket for the page; otherwise a page that
// tells the person what to do.
pub(crate) fn sign_in<B>(
    table: &Table,
    request: &Request<B>,
    origin: Origin<'_>,
) -> Response<ResponseBody> {
    let path = request
        .uri()
        .path_and_query()
        .map_or("/", |path| path.as_str());
    let api = table
        .routes
        .iter()
        .find(|route| route.to == Destination::Api);
    if let Some(api) = api
        && origin.secure
    {
        // The API is on this edge too, at the same port.
        let port = origin
            .authority
            .rsplit_once(':')
            .map(|(_, port)| port)
            .filter(|port| !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()))
            .map_or_else(String::new, |port| format!(":{port}"));
        let page = format!("{}{path}", origin.url());
        let location = format!(
            "https://{}{port}{}?response_type=code&client_id={EDGE_CLIENT}&redirect_uri={}",
            api.host,
            route::OAUTH_AUTHORIZE,
            utf8_percent_encode(&page, NON_ALPHANUMERIC)
        );
        let mut response = answer(StatusCode::SEE_OTHER, String::new());
        if let Ok(location) = HeaderValue::from_str(&location) {
            response.headers_mut().insert(header::LOCATION, location);
            return response;
        }
    }

    page(
        StatusCode::UNAUTHORIZED,
        "This page is for people of the project",
        "If you are one of them, open it from a terminal:",
        Some(&format!("{}{path}", origin.url())),
    )
}

// For a browser with a link to a screen that opens nothing.
pub(crate) fn ended_link() -> Response<ResponseBody> {
    page(
        StatusCode::FORBIDDEN,
        "This link no longer works",
        "Its time is up, or whoever made it may no longer use the sandbox. Ask them for another one.",
        None,
    )
}

// With the command that opens a page, if one does.
fn page(status: StatusCode, title: &str, text: &str, url: Option<&str>) -> Response<ResponseBody> {
    let command = url.map_or_default(command);
    answer(
        status,
        format!(
            "<!doctype html>\n<html lang=\"en\">\n<meta charset=\"utf-8\">\n\
             <meta name=\"viewport\" content=\"width=device-width\">\n\
             <title>{title}</title>\n\
             <style>:root {{ color-scheme: light dark }} \
             body {{ font: 1rem/1.5 system-ui, sans-serif; max-width: 40rem; margin: 15vh auto; padding: 0 1rem }} \
             h1 {{ font-size: 1.25rem }} \
             pre {{ white-space: pre-wrap; overflow-wrap: anywhere; border: 1px solid; padding: .75rem }}</style>\n\
             <h1>{title}</h1>\n<p>{text}</p>\n{command}</html>\n"
        ),
    )
}

fn command(url: &str) -> String {
    // It goes into a shell, and the page into a browser.
    let url = url.replace('\'', "%27").replace('\\', "%5C");
    let url = url
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    format!("<pre>capsid open '{url}'</pre>\n")
}

fn answer(status: StatusCode, html: String) -> Response<ResponseBody> {
    let mut response = Response::new(body::full(html));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    for (name, value) in [
        (
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        ),
        (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        (
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        ),
        (header::CONTENT_SECURITY_POLICY, POLICY),
    ] {
        headers.insert(name, value);
    }
    response
}
