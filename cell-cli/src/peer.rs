//! Standalone peer commands. Networking and local API behavior live in cell-p2p.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cell_p2p::{
    Config, Identity, PeerId, Runtime, Validator,
    local::{self, Objects, Reply, Request},
};
use clap::Subcommand;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

pub(super) async fn profile(path: &std::path::Path) -> io::Result<Config> {
    serde_json::from_slice(&read(path, 128 * 1024).await?).map_err(io::Error::other)
}

#[derive(Subcommand)]
pub(super) enum Commands {
    /// Explicitly create a persistent private peer identity. Does not start networking.
    Init {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Run one optional application peer and its private local socket.
    Run {
        #[arg(long)]
        state_dir: PathBuf,
        /// Strict JSON configuration with explicit peer permissions and limits.
        #[arg(long)]
        config: PathBuf,
        /// Serve binary framed echo on the configured echo-v1 protocol.
        #[arg(long)]
        echo: bool,
        /// Serve a small immutable opaque object on objects-v1, addressed by SHA-256.
        #[arg(long = "object")]
        objects: Vec<PathBuf>,
        /// Accept only 64-byte lowercase SHA-256 announcements through the gossip validator.
        #[arg(long)]
        validate_announcements: bool,
    },
    /// Inspect current identity, connections, budgets, subscriptions, and object digests.
    Inspect {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Exchange one binary frame. A dispatched failure has an explicitly uncertain outcome.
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
    /// Open an authorized raw byte stream using stdin and stdout, preserving half-close.
    Stream {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
        protocol: String,
    },
    /// Publish opaque bytes on an explicitly allowed application topic.
    Publish {
        #[arg(long)]
        state_dir: PathBuf,
        topic: String,
        #[arg(long)]
        input: PathBuf,
    },
    /// Print accepted gossip messages as JSON until interruption, lag, or deadline.
    Subscribe {
        #[arg(long)]
        state_dir: PathBuf,
        topic: String,
    },
    /// Announce the digest of an object served by this peer.
    Announce {
        #[arg(long)]
        state_dir: PathBuf,
        topic: String,
        digest: String,
    },
    /// Fetch an announced object and verify its SHA-256 before writing it locally.
    Fetch {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
        digest: String,
        #[arg(long)]
        output: PathBuf,
    },
    /// Close a peer's connections and deny new streams until configuration reload.
    Revoke {
        #[arg(long)]
        state_dir: PathBuf,
        peer: PeerId,
    },
}

pub(super) async fn run(command: Commands) -> io::Result<()> {
    let (directory, request, output, subscribe, raw) = match command {
        Commands::Init { state_dir } => {
            let identity = Identity::create(&state_dir)?;
            return super::print_json(
                &serde_json::json!({"peer": identity.peer_id(), "identity_version": 1}),
            );
        }
        Commands::Run {
            state_dir,
            config,
            echo,
            objects,
            validate_announcements,
        } => {
            let config = profile(&config).await?;
            config.validate().map_err(io::Error::other)?;
            if (echo && !config.protocols.contains("echo-v1"))
                || (!objects.is_empty() && !config.protocols.contains("objects-v1"))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "demo handlers require their configured protocol",
                ));
            }
            let objects = Objects::load(&objects, config.limits.frame_bytes).await?;
            let validator: Option<Validator> = validate_announcements.then(|| {
                Arc::new(|message: cell_p2p::GossipMessage| {
                    Box::pin(async move { local::valid_announcement(&message.data) })
                        as std::pin::Pin<Box<dyn Future<Output = bool> + Send>>
                }) as Validator
            });
            let runtime = Runtime::start(Identity::load(&state_dir)?, config, validator)
                .map_err(io::Error::other)?;
            let cancellation = CancellationToken::new();
            let server_cancellation = cancellation.clone();
            let mut server = tokio::spawn(async move {
                local::serve(runtime, &state_dir, objects, echo, server_cancellation).await
            });
            return tokio::select! {
                result = &mut server => result.map_err(io::Error::other)?.map_err(io::Error::other),
                signal = shutdown_signal() => {
                    cancellation.cancel();
                    let result = server.await.map_err(io::Error::other)?;
                    signal?;
                    result.map_err(io::Error::other)
                }
            };
        }
        Commands::Inspect { state_dir } => (state_dir, Request::Inspect, None, false, false),
        Commands::Request {
            state_dir,
            peer,
            protocol,
            input,
            output,
        } => {
            let bytes = read(&input, 1024 * 1024).await?;
            (
                state_dir,
                Request::Request {
                    peer,
                    protocol,
                    bytes,
                },
                Some(output),
                false,
                false,
            )
        }
        Commands::Stream {
            state_dir,
            peer,
            protocol,
        } => (
            state_dir,
            Request::Open { peer, protocol },
            None,
            false,
            true,
        ),
        Commands::Publish {
            state_dir,
            topic,
            input,
        } => {
            let bytes = read(&input, 64 * 1024).await?;
            (
                state_dir,
                Request::Publish { topic, bytes },
                None,
                false,
                false,
            )
        }
        Commands::Subscribe { state_dir, topic } => {
            (state_dir, Request::Subscribe { topic }, None, true, false)
        }
        Commands::Announce {
            state_dir,
            topic,
            digest,
        } => (
            state_dir,
            Request::Announce { topic, digest },
            None,
            false,
            false,
        ),
        Commands::Fetch {
            state_dir,
            peer,
            digest,
            output,
        } => (
            state_dir,
            Request::Fetch { peer, digest },
            Some(output),
            false,
            false,
        ),
        Commands::Revoke { state_dir, peer } => {
            (state_dir, Request::Revoke { peer }, None, false, false)
        }
    };
    let mut stream = tokio::time::timeout(
        Duration::from_secs(10),
        local::connect(&directory, &request),
    )
    .await
    .map_err(io::Error::other)?
    .map_err(io::Error::other)?;
    let value = reply(&mut stream).await?;
    if raw {
        let (mut reader, mut writer) = tokio::io::split(local::Tunnel::new(stream));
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
        return Ok(());
    }
    if let Some(output) = output {
        let bytes: Vec<u8> = serde_json::from_value(
            value
                .get("bytes")
                .cloned()
                .ok_or_else(|| io::Error::other("missing binary response"))?,
        )
        .map_err(io::Error::other)?;
        tokio::fs::write(output, bytes).await?;
    } else {
        super::print_json(&value)?;
    }
    if subscribe {
        loop {
            tokio::select! {
                signal = tokio::signal::ctrl_c() => { signal?; break; }
                value = reply(&mut stream) => super::print_json(&value?)?,
            }
        }
    }
    Ok(())
}

async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

async fn reply(stream: &mut tokio::net::UnixStream) -> io::Result<serde_json::Value> {
    match local::receive(stream).await.map_err(io::Error::other)? {
        Reply::Ok { value } => Ok(value),
        Reply::Error { message, uncertain } => Err(io::Error::other(if uncertain {
            format!("uncertain remote outcome: {message}")
        } else {
            message
        })),
    }
}

async fn read(path: &std::path::Path, maximum: usize) -> io::Result<Vec<u8>> {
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
