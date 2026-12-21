use std::fmt::Write as _;

use axum::{
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_model::{
    api::route,
    oauth::{self, Authorization, CLI_CLIENT},
    oidc::Provider,
};
use url::Url;

// Pages with no script, which no other site may frame.
const POLICY: &str = "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'";

const STYLE: &str = ":root { color-scheme: light dark } \
     body { font: 1rem/1.5 system-ui, sans-serif; max-width: 34rem; margin: 12vh auto; padding: 0 1rem } \
     h1 { font-size: 1.25rem } \
     form { display: inline } \
     button { font: inherit; margin: .25rem .5rem .25rem 0; padding: .4rem 1rem } \
     .warning { border-left: 3px solid; padding-left: .75rem }";

// Picks the provider to sign in through.
pub(crate) fn providers(
    authorization: &Authorization,
    handle: &str,
    providers: &[Provider],
) -> Response {
    let mut body = format!(
        "<p>{} asks to sign you in to {}.</p>\n",
        escape(&authorization.client.name),
        escape(&host(&authorization.issuer)),
    );
    for provider in providers {
        let _ = writeln!(
            body,
            "<form method=\"post\" action=\"{}\">\
             <input type=\"hidden\" name=\"request\" value=\"{}\">\
             <input type=\"hidden\" name=\"provider\" value=\"{}\">\
             <button>Sign in with {}</button></form>",
            route::OAUTH_PROVIDER,
            escape(handle),
            provider.id,
            escape(provider.name.as_str()),
        );
    }
    html(StatusCode::OK, "Sign in", &body)
}

// Asks the person whether the client may act for them. A client's name is
// its own claim, so the page names the hosts it can't fake: where its
// document lives and where it sends the person back to.
pub(crate) fn consent(authorization: &Authorization, state: &str) -> Response {
    let client = &authorization.client;
    let person = authorization
        .person
        .as_ref()
        .map_or("you", |person| person.name.as_str());
    let source = if client.id.starts_with("https://") {
        format!("Its description is at {}.", escape(&host(&client.id)))
    } else if client.id == CLI_CLIENT {
        String::new()
    } else {
        "It registered itself; nobody checked its name.".to_owned()
    };
    let mut body = format!(
        "<p><strong>{name}</strong> asks to act as {person} in {api}, with every role you hold there.</p>\n\
         <p>{source} It sends you back to {back}.</p>\n",
        name = escape(&client.name),
        person = escape(person),
        api = escape(&host(&authorization.issuer)),
        back = escape(&host(&authorization.redirect_uri)),
    );
    if oauth::only_loopback(&client.redirect_uris) {
        body.push_str(
            "<p class=\"warning\">It sends you back to a program on this computer. \
             Allow it only if you started that program yourself.</p>\n",
        );
    }

    let _ = writeln!(
        body,
        "<form method=\"post\" action=\"{}\">\
         <input type=\"hidden\" name=\"state\" value=\"{}\">\
         <button name=\"decision\" value=\"allow\">Allow</button>\
         <button name=\"decision\" value=\"deny\">Deny</button></form>",
        route::OAUTH_CONSENT,
        escape(state),
    );
    html(StatusCode::OK, "Allow this app?", &body)
}

// Why a sign-in stopped, when it can't go back to the client.
pub(crate) fn refusal(title: &str, reason: &str) -> Response {
    html(
        StatusCode::BAD_REQUEST,
        title,
        &format!("<p>{}</p>\n", escape(reason)),
    )
}

fn host(url: &str) -> String {
    Url::parse(url)
        .ok()
        .and_then(|url| {
            let host = url.host_str()?.to_owned();
            Some(match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host,
            })
        })
        .unwrap_or_else(|| url.to_owned())
}

fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            character => escaped.push(character),
        }
    }
    escaped
}

fn html(status: StatusCode, title: &str, body: &str) -> Response {
    let page = format!(
        "<!doctype html>\n<html lang=\"en\">\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width\">\n\
         <title>{title}</title>\n<style>{STYLE}</style>\n<h1>{title}</h1>\n{body}</html>\n",
        title = escape(title),
    );
    (
        status,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
            (
                header::REFERRER_POLICY,
                HeaderValue::from_static("no-referrer"),
            ),
            (
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(POLICY),
            ),
            (header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY")),
        ],
        page,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_page_escapes_what_a_client_wrote() {
        assert_eq!(
            escape("<script>\"x\" & 'y'</script>"),
            "&lt;script&gt;&quot;x&quot; &amp; &#39;y&#39;&lt;/script&gt;"
        );
        assert_eq!(host("https://claude.ai/oauth/metadata"), "claude.ai");
        assert_eq!(host("http://127.0.0.1:4000/callback"), "127.0.0.1:4000");
    }
}
