mod demo;

use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use cell_p2p::{
    Config, Identity, LocalReply, LocalRequest, PeerId, Runtime, Tunnel, connect_local,
    receive_local,
};
use cell_protocol::ContentDigest;
use clap::Subcommand;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use tokio_util::sync::CancellationToken;

use demo::{Demo, ECHO_PROTOCOL, OBJECTS_PROTOCOL, Objects};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_PROFILE_BYTES: usize = 128 * 1024;

const MAX_REQUEST_BYTES: usize = 1024 * 1024;

const MAX_PUBLISH_BYTES: usize = 64 * 1024;

pub(crate) async fn profile(path: &Path) -> io::Result<Config> {
    serde_json::from_slice(&read(path, MAX_PROFILE_BYTES).await?).map_err(io::Error::other)
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    Init {
        #[arg(long)]
        state_dir: PathBuf,
    },

    Run {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        config: PathBuf,

        #[arg(long)]
        echo: bool,

        #[arg(long = "object")]
        objects: Vec<PathBuf>,

        #[arg(long)]
        validate_announcements: bool,
    },

    Inspect {
        #[arg(long)]
        state_dir: PathBuf,
    },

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

pub(crate) async fn run(command: Commands) -> io::Result<()> {
    match command {
        Commands::Init { state_dir } => {
            let identity = Identity::create(&state_dir)?;
            super::print_json(
                &serde_json::json!({"peer": identity.peer_id(), "identity_version": 1}),
            )
        }
        Commands::Run {
            state_dir,
            config,
            echo,
            objects,
            validate_announcements,
        } => serve(&state_dir, &config, echo, &objects, validate_announcements).await,
        Commands::Inspect { state_dir } => print(&state_dir, &LocalRequest::Inspect).await,
        Commands::Request {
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
            tokio::fs::write(output, bytes).await
        }
        Commands::Stream {
            state_dir,
            peer,
            protocol,
        } => stream(&state_dir, &LocalRequest::Open { peer, protocol }).await,
        Commands::Publish {
            state_dir,
            topic,
            input,
        } => {
            let bytes = read(&input, MAX_PUBLISH_BYTES).await?;
            print(&state_dir, &LocalRequest::Publish { topic, bytes }).await
        }
        Commands::Subscribe { state_dir, topic } => subscribe(&state_dir, topic).await,
        Commands::Announce {
            state_dir,
            topic,
            digest,
        } => {
            let bytes = digest_from_hex(&digest)?.hex().as_bytes().to_vec();
            print(&state_dir, &LocalRequest::Publish { topic, bytes }).await
        }
        Commands::Fetch {
            state_dir,
            peer,
            digest,
            output,
        } => fetch(&state_dir, peer, &digest, &output).await,
        Commands::Revoke { state_dir, peer } => {
            print(&state_dir, &LocalRequest::Revoke { peer }).await
        }
    }
}

async fn serve(
    state_dir: &Path,
    config: &Path,
    echo: bool,
    objects: &[PathBuf],
    validate_announcements: bool,
) -> io::Result<()> {
    let config = profile(config).await?;
    config.validate().map_err(io::Error::other)?;
    if (echo && !config.protocols.contains(ECHO_PROTOCOL))
        || (!objects.is_empty() && !config.protocols.contains(OBJECTS_PROTOCOL))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "demo handlers require their configured protocol",
        ));
    }

    let demo = Demo {
        echo,
        objects: Objects::load(objects, config.limits.frame_bytes).await?,
    };
    let validator = validate_announcements.then(demo::announcement_validator);
    let runtime =
        Runtime::start(Identity::load(state_dir)?, config, validator).map_err(io::Error::other)?;
    let cancellation = CancellationToken::new();
    let server_cancellation = cancellation.clone();
    let directory = state_dir.to_owned();
    let mut server =
        tokio::spawn(
            async move { demo::serve(runtime, &directory, demo, server_cancellation).await },
        );
    tokio::select! {
        result = &mut server => result.map_err(io::Error::other)?.map_err(io::Error::other),
        signal = shutdown_signal() => {
            cancellation.cancel();
            let result = server.await.map_err(io::Error::other)?;
            signal?;
            result.map_err(io::Error::other)
        }
    }
}

async fn fetch(state_dir: &Path, peer: PeerId, digest: &str, output: &Path) -> io::Result<()> {
    let digest = digest_from_hex(digest)?;
    let request = LocalRequest::Request {
        peer,
        protocol: OBJECTS_PROTOCOL.into(),
        bytes: digest.hex().as_bytes().to_vec(),
    };
    let response = response_bytes(&call(state_dir, &request).await?)?;
    let object = demo::object_payload(&response)?;
    if ContentDigest::of(object) != digest {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "object content digest mismatch",
        ));
    }
    tokio::fs::write(output, object).await
}

fn digest_from_hex(digest: &str) -> io::Result<ContentDigest> {
    Ok(ContentDigest::from_hex(digest)?)
}

async fn open(directory: &Path, request: &LocalRequest) -> io::Result<UnixStream> {
    tokio::time::timeout(CONNECT_TIMEOUT, connect_local(directory, request))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "local peer API did not answer"))?
        .map_err(io::Error::other)
}

async fn call(directory: &Path, request: &LocalRequest) -> io::Result<serde_json::Value> {
    reply(&mut open(directory, request).await?).await
}

async fn print(directory: &Path, request: &LocalRequest) -> io::Result<()> {
    super::print_json(&call(directory, request).await?)
}

async fn subscribe(directory: &Path, topic: String) -> io::Result<()> {
    let mut stream = open(directory, &LocalRequest::Subscribe { topic }).await?;
    loop {
        tokio::select! {
            signal = tokio::signal::ctrl_c() => return signal,
            value = reply(&mut stream) => super::print_json(&value?)?,
        }
    }
}

async fn stream(directory: &Path, request: &LocalRequest) -> io::Result<()> {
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
    reader.unsplit(writer).finish().await
}

fn response_bytes(value: &serde_json::Value) -> io::Result<Vec<u8>> {
    let bytes = value
        .get("bytes")
        .cloned()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing binary response"))?;
    serde_json::from_value(bytes).map_err(io::Error::other)
}

async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

async fn reply(stream: &mut UnixStream) -> io::Result<serde_json::Value> {
    match receive_local(stream).await.map_err(io::Error::other)? {
        LocalReply::Ok { value } => Ok(value),
        LocalReply::Error { message, uncertain } => Err(io::Error::other(if uncertain {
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
