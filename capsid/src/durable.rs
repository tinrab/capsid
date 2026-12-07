use std::{
    io::Write,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Attachment, Client};
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{
    api::route,
    durable::{ClassRequest, ClassSpec, Durable, DurableClass, Inspection, parse_target},
};
use capsid_protocol::ErrorReport;
use clap::Subcommand;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::interval,
};

use crate::{cli::RequestArgs, definition::read_definition, output};

const MAX_CONNECTIONS: usize = 16;

const MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

// The shortest wait between two activations that keep a forwarded sandbox up.
const MIN_RENEWAL: Duration = Duration::from_secs(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(subcommand)]
    Class(ClassCommand),

    // The sandboxes of a class.
    Ls {
        class: String,
    },

    Inspect {
        target: String,
    },

    // Starts the sandbox for a key, creating it on first use, and waits until
    // it is ready.
    Activate {
        target: String,
    },

    // Replaces the sandbox's instance; its volume stays.
    Restart {
        target: String,
    },

    // Removes the sandbox with its instance and volume.
    Rm {
        target: String,
    },

    // Forwards a local port to the class port of the sandbox, keeping it up
    // while connections are open.
    Forward {
        target: String,

        #[arg(default_value_t = 0)]
        local_port: u16,
    },

    // Sends one HTTP request to the class port and prints the response body.
    Fetch {
        target: String,

        #[arg(default_value = "/")]
        path: String,

        #[arg(long, short = 'X', default_value = "GET")]
        method: String,

        #[arg(long, short = 'd')]
        data: Option<String>,
    },
}

#[derive(Subcommand)]
pub(crate) enum ClassCommand {
    Create {
        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Applies a changed definition; a change to what the sandboxes run makes
    // a new revision, which each sandbox moves to the next time it starts.
    Update {
        target: String,

        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect {
        target: String,
    },

    Rm {
        target: String,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Class(command) => class(command, client, json).await?,
        Command::Ls { class } => {
            let result: Vec<Durable> = client
                .get(&route::durables(route::selector(&class)?))
                .await?;
            output::describe(json, &result)?;
        }
        Command::Inspect { target } => {
            let (class, key) = parse_target(&target)?;
            let result: Inspection = client.get(&route::durable(class, key)).await?;
            output::describe(json, &result)?;
        }
        Command::Activate { target } => {
            let result = activate(client, &target).await?;
            output::show(json, &result, |out| match &result.instance {
                Some(instance) => writeln!(out, "{}", instance.id),
                None => Ok(()),
            })?;
        }
        Command::Restart { target } => {
            let (class, key) = parse_target(&target)?;
            let result: Durable = client
                .post(&route::durable_restart(class, key), &())
                .await?;
            output::describe(json, &result)?;
        }
        Command::Rm { target } => {
            let (class, key) = parse_target(&target)?;
            let result: Durable = client.post(&route::durable_remove(class, key), &()).await?;
            output::describe(json, &result)?;
        }
        Command::Forward { target, local_port } => forward(client, &target, local_port).await?,
        Command::Fetch {
            target,
            path,
            method,
            data,
        } => return fetch(client, &target, &path, &method, data.as_deref()).await,
    }
    Ok(ExitCode::SUCCESS)
}

async fn class(command: ClassCommand, client: &Client, json: bool) -> Result<()> {
    match command {
        ClassCommand::Create { file, request } => {
            let request = ClassRequest {
                spec: read_definition::<ClassSpec>(&file)?,
                request_id: request.announce("durable class", json),
            };
            let result: DurableClass = client.post(route::DURABLE_CLASSES, &request).await?;
            output::describe(json, &result)?;
        }
        ClassCommand::Update {
            target,
            file,
            request,
        } => {
            let request = ClassRequest {
                spec: read_definition::<ClassSpec>(&file)?,
                request_id: request.announce("durable class", json),
            };
            let path = route::durable_class_update(route::selector(&target)?);
            let result: DurableClass = client.post(&path, &request).await?;
            output::describe(json, &result)?;
        }
        ClassCommand::Ls => {
            let result: Vec<DurableClass> = client.get(route::DURABLE_CLASSES).await?;
            output::describe(json, &result)?;
        }
        ClassCommand::Inspect { target } => {
            let result: DurableClass = client
                .get(&route::durable_class(route::selector(&target)?))
                .await?;
            output::describe(json, &result)?;
        }
        ClassCommand::Rm { target } => {
            let path = route::durable_class_remove(route::selector(&target)?);
            let result: DurableClass = client.post(&path, &()).await?;
            output::describe(json, &result)?;
        }
    }
    Ok(())
}

async fn activate(client: &Client, target: &str) -> Result<Inspection> {
    let (class, key) = parse_target(target)?;
    client
        .post(&route::durable_activate(class, key), &())
        .await
        .map_err(Error::from)
}

// Activates the sandbox and connects to its class port.
async fn connect(client: &Client, target: &str, class: &DurableClass) -> Result<Attachment> {
    let inspection = activate(client, target).await?;
    let instance = inspection
        .instance
        .ok_or_else(|| Error::conflict("the durable sandbox has no instance"))?;
    Ok(client.attach_tcp(instance.id, class.spec.port).await?)
}

async fn find_class(client: &Client, target: &str) -> Result<DurableClass> {
    let (class, _) = parse_target(target)?;
    Ok(client.get(&route::durable_class(class)).await?)
}

async fn forward(client: &Client, target: &str, local_port: u16) -> Result<()> {
    let class = find_class(client, target).await?;
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, local_port)).await?;
    let mut shutdown = Shutdown::listen()?;
    eprintln!(
        "forwarding {} -> durable sandbox {target} port {}",
        listener.local_addr()?,
        class.spec.port
    );
    let renewal = Duration::from_millis(class.spec.idle_ms / 3).max(MIN_RENEWAL);
    let mut renew = interval(renewal);
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(()),
            Some(()) = connections.next(), if !connections.is_empty() => {}
            _ = renew.tick(), if !connections.is_empty() => {
                if let Err(error) = activate(client, target).await {
                    eprintln!("durable sandbox {target} activation: {}", error.report());
                }
            }
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (socket, _) = accepted?;
                connections.push(relay(client, target, &class, socket));
            }
        }
    }
}

async fn relay(client: &Client, target: &str, class: &DurableClass, mut socket: TcpStream) {
    let result = async {
        let mut remote = connect(client, target, class).await?;
        tokio::io::copy_bidirectional(&mut socket, &mut remote).await?;
        Ok::<_, Error>(())
    }
    .await;
    if let Err(error) = result {
        eprintln!(
            "durable sandbox {target} forwarding connection: {}",
            error.report()
        );
    }
}

// HTTP/1.0 with `Connection: close`, so the response ends with the stream and
// needs no chunked decoding.
async fn fetch(
    client: &Client,
    target: &str,
    path: &str,
    method: &str,
    data: Option<&str>,
) -> Result<ExitCode> {
    if !path.starts_with('/') || path.contains(['\r', '\n', ' ']) {
        return Err(Error::invalid(
            "the request path starts with / and has no spaces",
        ));
    }

    if method.is_empty() || !method.bytes().all(|byte| byte.is_ascii_uppercase()) {
        return Err(Error::invalid(
            "the request method is an uppercase word such as GET",
        ));
    }

    let class = find_class(client, target).await?;
    let mut remote = connect(client, target, &class).await?;
    let body = data.unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    remote.write_all(request.as_bytes()).await?;
    remote.flush().await?;
    let mut response = Vec::new();
    (&mut remote)
        .take(MAX_RESPONSE_BYTES)
        .read_to_end(&mut response)
        .await?;
    let (status, body) = parse_response(&response)?;
    std::io::stdout().write_all(body)?;
    if (200..400).contains(&status) {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("HTTP status {status}");
        Ok(ExitCode::FAILURE)
    }
}

pub(crate) fn parse_response(response: &[u8]) -> Result<(u16, &[u8])> {
    let malformed = || Error::invalid("the sandbox sent a malformed HTTP response");
    let end = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(malformed)?;
    let head = std::str::from_utf8(&response[..end]).map_err(|_| malformed())?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(malformed)?;
    Ok((status, &response[end + 4..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_response_splits_into_status_and_body() -> Result {
        let (status, body) = parse_response(b"HTTP/1.0 404 Not Found\r\nA: b\r\n\r\nmissing")?;
        assert_eq!((status, body), (404, &b"missing"[..]));
        assert!(parse_response(b"HTTP/1.0 200 OK\r\n").is_err());
        assert!(parse_response(b"garbage\r\n\r\n").is_err());
        Ok(())
    }
}
