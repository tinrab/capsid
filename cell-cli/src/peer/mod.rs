mod demo;

use std::{
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use cell::error::{Error, Result};
use cell_p2p::{
    Config, Identity, LocalReply, LocalRequest, PeerId, Runtime, Tunnel, connect_local,
    receive_local,
};
use cell_protocol::ContentDigest;
use clap::{Args, Subcommand};
use serde::Serialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use tokio_util::sync::CancellationToken;

use demo::{Demo, ECHO_PROTOCOL, OBJECTS_PROTOCOL, Objects};

use crate::{cli::StateDirArgs, output};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_PROFILE_BYTES: usize = 128 * 1024;

const MAX_REQUEST_BYTES: usize = 1024 * 1024;

const MAX_PUBLISH_BYTES: usize = 64 * 1024;

const IDENTITY_VERSION: u32 = 1;

pub(crate) async fn profile(path: &Path) -> Result<Config> {
    serde_json::from_slice(&read(path, MAX_PROFILE_BYTES).await?)
        .map_err(|error| Error::invalid("invalid peer profile").with_source(error))
}

#[derive(Subcommand)]
pub(crate) enum Command {
    Init(StateDirArgs),

    Run {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        config: PathBuf,

        #[command(flatten)]
        demo: DemoArgs,
    },

    Inspect(StateDirArgs),

    Request {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
        protocol: String,
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },

    Stream {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
        protocol: String,
    },

    Publish {
        #[arg(long)]
        state_dir: PathBuf,
        topic: String,
        #[arg(long)]
        input: PathBuf,
    },

    Subscribe {
        #[arg(long)]
        state_dir: PathBuf,
        topic: String,
    },

    Announce {
        #[arg(long)]
        state_dir: PathBuf,
        topic: String,
        digest: String,
    },

    Fetch {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
        digest: String,
        #[arg(long)]
        output: PathBuf,
    },

    Revoke {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
    },
}

// Handlers for the demonstration protocols that the p2p acceptance suites use.
#[derive(Args)]
pub(crate) struct DemoArgs {
    #[arg(long)]
    echo: bool,

    #[arg(long = "object")]
    objects: Vec<PathBuf>,

    #[arg(long)]
    validate_announcements: bool,
}

#[derive(Serialize)]
struct Created {
    peer: PeerId,
    identity_version: u32,
}

pub(crate) async fn run(command: Command) -> Result<ExitCode> {
    match command {
        Command::Init(args) => {
            let identity = Identity::create(&args.state_dir)?;
            output::print_json(&Created {
                peer: identity.peer_id(),
                identity_version: IDENTITY_VERSION,
            })?;
        }
        Command::Run {
            state_dir,
            config,
            demo,
        } => serve(&state_dir, &config, demo).await?,
        Command::Inspect(args) => print(&args.state_dir, &LocalRequest::Inspect).await?,
        Command::Request {
            state_dir,
            peer,
            protocol,
            input,
            output,
        } => {
            let bytes = read(&input, MAX_REQUEST_BYTES).await?;
            let request = LocalRequest::Request {
                peer,
                protocol,
                bytes,
            };
            let bytes = response_bytes(&call(&state_dir, &request).await?)?;
            tokio::fs::write(output, bytes).await?;
        }
        Command::Stream {
            state_dir,
            peer,
            protocol,
        } => stream(&state_dir, &LocalRequest::Open { peer, protocol }).await?,
        Command::Publish {
            state_dir,
            topic,
            input,
        } => {
            let bytes = read(&input, MAX_PUBLISH_BYTES).await?;
            print(&state_dir, &LocalRequest::Publish { topic, bytes }).await?;
        }
        Command::Subscribe { state_dir, topic } => subscribe(&state_dir, topic).await?,
        Command::Announce {
            state_dir,
            topic,
            digest,
        } => {
            let bytes = ContentDigest::from_hex(&digest)?.hex().as_bytes().to_vec();
            print(&state_dir, &LocalRequest::Publish { topic, bytes }).await?;
        }
        Command::Fetch {
            state_dir,
            peer,
            digest,
            output,
        } => fetch(&state_dir, peer, &digest, &output).await?,
        Command::Revoke { state_dir, peer } => {
            print(&state_dir, &LocalRequest::Revoke { peer }).await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn serve(state_dir: &Path, config: &Path, args: DemoArgs) -> Result<()> {
    let config = profile(config).await?;
    config.validate()?;
    if (args.echo && !config.protocols.contains(ECHO_PROTOCOL))
        || (!args.objects.is_empty() && !config.protocols.contains(OBJECTS_PROTOCOL))
    {
        return Err(Error::invalid(
            "demo handlers require their configured protocol",
        ));
    }

    let demo = Demo {
        echo: args.echo,
        objects: Objects::load(&args.objects, config.limits.frame_bytes).await?,
    };
    let validator = args
        .validate_announcements
        .then(demo::announcement_validator);
    let runtime = Runtime::start(Identity::load(state_dir)?, config, validator)?;
    let cancellation = CancellationToken::new();
    let server_cancellation = cancellation.clone();
    let directory = state_dir.to_owned();
    let mut server =
        tokio::spawn(
            async move { demo::serve(runtime, &directory, demo, server_cancellation).await },
        );
    tokio::select! {
        result = &mut server => Ok(result??),
        signal = shutdown_signal() => {
            cancellation.cancel();
            let result = server.await?;
            signal?;
            Ok(result?)
        }
    }
}

async fn fetch(state_dir: &Path, peer: PeerId, digest: &str, output: &Path) -> Result<()> {
    let digest = ContentDigest::from_hex(digest)?;
    let request = LocalRequest::Request {
        peer,
        protocol: OBJECTS_PROTOCOL.into(),
        bytes: digest.hex().as_bytes().to_vec(),
    };
    let response = response_bytes(&call(state_dir, &request).await?)?;
    let object = demo::object_payload(&response)?;
    if ContentDigest::of(object) != digest {
        return Err(Error::internal("object content digest mismatch"));
    }

    tokio::fs::write(output, object).await?;
    Ok(())
}

async fn open(directory: &Path, request: &LocalRequest) -> Result<UnixStream> {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, connect_local(directory, request))
        .await
        .map_err(|_| Error::timed_out("local peer API did not answer"))??;
    Ok(stream)
}

// The local peer API answers in the shapes of the cell-p2p runtime, which
// this command relays without interpreting.
async fn call(directory: &Path, request: &LocalRequest) -> Result<serde_json::Value> {
    reply(&mut open(directory, request).await?).await
}

async fn print(directory: &Path, request: &LocalRequest) -> Result<()> {
    output::print_json(&call(directory, request).await?)?;
    Ok(())
}

async fn subscribe(directory: &Path, topic: String) -> Result<()> {
    let mut stream = open(directory, &LocalRequest::Subscribe { topic }).await?;
    loop {
        tokio::select! {
            signal = tokio::signal::ctrl_c() => return Ok(signal?),
            value = reply(&mut stream) => output::print_json(&value?)?,
        }
    }
}

async fn stream(directory: &Path, request: &LocalRequest) -> Result<()> {
    let mut stream = open(directory, request).await?;
    reply(&mut stream).await?;
    let (mut reader, mut writer) = tokio::io::split(Tunnel::new(stream));
    let upload = async {
        tokio::io::copy(&mut tokio::io::stdin(), &mut writer).await?;
        writer.shutdown().await
    };
    let download = async {
        tokio::io::copy(&mut reader, &mut tokio::io::stdout())
            .await
            .map(|_| ())
    };
    tokio::try_join!(upload, download)?;
    reader.unsplit(writer).finish().await?;
    Ok(())
}

fn response_bytes(value: &serde_json::Value) -> Result<Vec<u8>> {
    let bytes = value
        .get("bytes")
        .cloned()
        .ok_or_else(|| Error::internal("missing binary response"))?;
    Ok(serde_json::from_value(bytes)?)
}

async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

async fn reply(stream: &mut UnixStream) -> Result<serde_json::Value> {
    match receive_local(stream).await? {
        LocalReply::Ok { value } => Ok(value),
        LocalReply::Error { message, uncertain } => Err(Error::internal(if uncertain {
            format!("uncertain remote outcome: {message}")
        } else {
            message
        })),
    }
}

async fn read(path: &Path, maximum: usize) -> io::Result<Vec<u8>> {
    let file = tokio::fs::File::open(path).await?;
    let mut bytes = Vec::new();
    file.take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > maximum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "input exceeds limit",
        ));
    }
    Ok(bytes)
}
