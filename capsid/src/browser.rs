use std::{net::Ipv4Addr, process::Stdio, time::Duration};

use capsid_client::{Client, Credentials};
use capsid_core::{
    ErrorReport as _,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_model::{
    access::{Principal, Whoami},
    api::route,
    oauth::{
        AUTHORIZATION_CODE, CLI_CALLBACK_PATH, CLI_CLIENT, CODE, REQUEST_TTL_MS, S256, TokenReply,
    },
    oidc::Session,
};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    process, time,
};
use url::{Url, form_urlencoded};

const MAX_REQUEST_BYTES: usize = bytes_usize(8 * KIB);

// How long the browser has to send its request once it connected.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

const SIGNED_IN: &str = "<!doctype html>\n<meta charset=\"utf-8\">\n<title>Signed in</title>\n\
     <p>You are signed in to Capsid. You can close this tab.</p>\n";

const FAILED: &str = "<!doctype html>\n<meta charset=\"utf-8\">\n<title>Not signed in</title>\n\
     <p>The sign-in did not finish. The terminal says why.</p>\n";

// Opens `url` in the person's browser; false when there is none to open.
pub(crate) async fn open(url: &str) -> bool {
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    process::Command::new(opener)
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success())
}

// Signs a person in through the route to the API at `credentials.url`, as
// the built-in `capsid` OAuth client: the browser comes back to a loopback
// port with a code, which the token endpoint changes for a session.
pub(crate) async fn sign_in(credentials: &Credentials) -> Result<(Session, String)> {
    let base = credentials
        .url
        .as_deref()
        .ok_or_else(|| Error::invalid("a sign-in in a browser needs the API's URL"))?
        .trim_end_matches('/');
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let redirect_uri = format!(
        "http://127.0.0.1:{}{CLI_CALLBACK_PATH}",
        listener.local_addr()?.port()
    );
    // A resource in a project offers that project's providers too.
    let project = credentials
        .sign_in
        .as_ref()
        .and_then(|sign_in| sign_in.project.as_deref());
    let resource = match project {
        Some(project) => format!(
            "{base}{}",
            route::mcp_project(utf8_percent_encode(project, NON_ALPHANUMERIC))
        ),
        None => base.to_owned(),
    };
    let state = capsid_oidc::random()?;
    let verifier = capsid_oidc::random()?;
    let mut authorize = Url::parse(&format!("{base}{}", route::OAUTH_AUTHORIZE))
        .map_err(|error| Error::invalid("the API's URL is not a URL").with_source(error))?;
    authorize
        .query_pairs_mut()
        .append_pair("response_type", CODE)
        .append_pair("client_id", CLI_CLIENT)
        .append_pair("redirect_uri", &redirect_uri)
        .append_pair("state", &state)
        .append_pair("code_challenge", &capsid_oidc::challenge(&verifier))
        .append_pair("code_challenge_method", S256)
        .append_pair("resource", &resource);
    eprintln!("To sign in, open {authorize}");
    if !open(authorize.as_str()).await {
        eprintln!("no browser could be opened here; open the link yourself");
    }

    let code = time::timeout(
        Duration::from_millis(REQUEST_TTL_MS),
        callback(&listener, &state),
    )
    .await
    .map_err(|elapsed| {
        Error::timed_out("the browser did not come back in time").with_source(elapsed)
    })??;
    let client = Client::https(credentials)?;
    let reply: TokenReply = client
        .post_form(
            route::OAUTH_TOKEN,
            &[
                ("grant_type", AUTHORIZATION_CODE),
                (CODE, &code),
                ("redirect_uri", &redirect_uri),
                ("client_id", CLI_CLIENT),
                ("code_verifier", &verifier),
            ],
        )
        .await?;
    let session = session(credentials, &reply.access_token).await?;
    Ok((session, reply.access_token))
}

// The session a new access token belongs to.
async fn session(credentials: &Credentials, token: &str) -> Result<Session> {
    let mut signed_in = credentials.clone();
    signed_in.token = Some(token.to_owned());
    let client = Client::https(&signed_in)?;
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let Principal::Person { session, .. } = whoami.principal else {
        return Err(Error::internal("the token endpoint gave no session"));
    };
    let sessions: Vec<Session> = client.get(route::SESSIONS).await?;
    sessions
        .into_iter()
        .find(|known| known.id == session)
        .ok_or_else(|| Error::internal("the new session is not among the person's"))
}

// Waits for the browser to come back with the code of this sign-in.
async fn callback(listener: &TcpListener, state: &str) -> Result<String> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        let Ok(Ok(target)) = time::timeout(READ_TIMEOUT, target(&mut stream)).await else {
            continue;
        };
        let Some(query) = target
            .strip_prefix(CLI_CALLBACK_PATH)
            .and_then(|rest| rest.strip_prefix('?'))
        else {
            let _ = answer(&mut stream, "404 Not Found", "").await;
            continue;
        };

        let pairs: Vec<(String, String)> = form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect();
        let value = |name: &str| {
            pairs
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        };
        if value("state").as_deref() != Some(state) {
            let _ = answer(&mut stream, "400 Bad Request", FAILED).await;
            continue;
        }

        let outcome = match (value("code"), value("error")) {
            (Some(code), None) => Ok(code),
            (_, error) => Err(Error::denied(format!(
                "the sign-in failed: {}",
                value("error_description")
                    .or(error)
                    .unwrap_or_else(|| "no code came back".to_owned())
            ))),
        };
        let page = if outcome.is_ok() { SIGNED_IN } else { FAILED };
        if let Err(error) = answer(&mut stream, "200 OK", page).await {
            eprintln!(
                "warning: the browser was not told the outcome: {}",
                error.report()
            );
        }
        return outcome;
    }
}

// The request target of a GET, such as /callback?code=...
async fn target(stream: &mut TcpStream) -> Result<String> {
    let mut head = Vec::new();
    let mut buffer = [0; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream.read(&mut buffer).await?;
        if read == 0 || head.len() + read > MAX_REQUEST_BYTES {
            return Err(Error::invalid("the browser's request is not one to answer"));
        }

        head.extend_from_slice(&buffer[..read]);
    }

    let line = head.split(|byte| *byte == b'\r').next().unwrap_or_default();
    let line = String::from_utf8_lossy(line);
    let mut words = line.split(' ');
    match (words.next(), words.next()) {
        (Some("GET"), Some(target)) => Ok(target.to_owned()),
        _ => Err(Error::invalid("the browser's request is not a GET")),
    }
}

async fn answer(stream: &mut TcpStream, status: &str, page: &str) -> Result<()> {
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/html; charset=utf-8\r\n\
         content-length: {}\r\ncache-control: no-store\r\nconnection: close\r\n\r\n{page}",
        page.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await?;
    Ok(())
}
