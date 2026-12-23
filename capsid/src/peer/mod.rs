mod demo;

use std::{
    fs::File,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_core::{
    len_u64,
    units::{KIB, MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::{Shutdown, with_deadline};
use capsid_p2p::{
    Config, IDENTITY_VERSION, Identity, LocalReply, LocalRequest, PeerId, Runtime, Tunnel,
    connect_local, receive_local,
};
use capsid_protocol::{ContentDigest, read_bounded};
use clap::{Args, Subcommand};
use serde::Serialize;
use tokio::{
    fs,
    io::{self, AsyncWriteExt},
    net::UnixStream,
    task,
};
use tokio_util::sync::CancellationToken;

use crate::{
    cli::StateDirArgs,
    output::Output,
    peer::demo::{Demo, ECHO_PROTOCOL, OBJECTS_PROTOCOL, Objects},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_PROFILE_BYTES: usize = bytes_usize(128 * KIB);

const MAX_REQUEST_BYTES: usize = bytes_usize(MIB);

const MAX_PUBLISH_BYTES: usize = bytes_usize(64 * KIB);

pub(crate) async fn profile(path: &Path) -> Result<Config> {
    serde_json::from_slice(&read(path, MAX_PROFILE_BYTES).await?)
        .map_err(|error| Error::invalid("invalid peer profile").with_source(error))
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a peer identity")]
    Init(StateDirArgs),

    #[command(about = "Run the peer until it is stopped")]
    Run {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The file that sets the peer's networking")]
        config: PathBuf,

        #[command(flatten)]
        demo: DemoArgs,
    },

    #[command(about = "Show the running peer and its connections")]
    Inspect(StateDirArgs),

    #[command(about = "Send a file to a peer as one request and write its answer to a file")]
    Request {
        #[command(flatten)]
        state: StateDirArgs,

        peer: PeerId,

        protocol: String,

        #[arg(long, help = "The file to send")]
        input: PathBuf,

        #[arg(long = "output", help = "The file to write")]
        file: PathBuf,
    },

    #[command(about = "Connect standard input and output to a stream with a peer")]
    Stream {
        #[command(flatten)]
        state: StateDirArgs,

        peer: PeerId,

        protocol: String,
    },

    #[command(about = "Publish a file on a topic")]
    Publish {
        #[command(flatten)]
        state: StateDirArgs,

        topic: String,

        #[arg(long, help = "The file to send")]
        input: PathBuf,
    },

    #[command(about = "Print the messages of a topic as they arrive")]
    Subscribe {
        #[command(flatten)]
        state: StateDirArgs,

        topic: String,
    },

    #[command(about = "Publish a digest on a topic")]
    Announce {
        #[command(flatten)]
        state: StateDirArgs,

        topic: String,

        digest: String,
    },

    #[command(about = "Fetch an object from a peer by its digest")]
    Fetch {
        #[command(flatten)]
        state: StateDirArgs,

        peer: PeerId,

        digest: String,

        #[arg(long = "output", help = "The file to write")]
        file: PathBuf,
    },

    #[command(about = "Refuse a peer from now on")]
    Revoke {
        #[command(flatten)]
        state: StateDirArgs,

        peer: PeerId,
    },
}

// Handlers for the demonstration protocols that the p2p acceptance suites
// use; hidden because they are test scaffolding, not a user feature.
#[derive(Args)]
pub(crate) struct DemoArgs {
    #[arg(long, hide = true)]
    echo: bool,

    #[arg(long = "object", hide = true)]
    objects: Vec<PathBuf>,

    #[arg(long, hide = true)]
    validate_announcements: bool,
}

#[derive(Serialize)]
struct Created {
    peer: PeerId,

    identity_version: u32,
}

pub(crate) async fn run(command: Command, output: Output) -> Result<ExitCode> {
    match command {
        Command::Init(args) => {
            let identity = Identity::create(&args.state_dir)?;
            output.describe(&Created {
                peer: identity.peer_id(),
                identity_version: IDENTITY_VERSION,
            })?;
        }
        Command::Run {
            state,
            config,
            demo,
        } => serve(&state.state_dir, &config, demo).await?,
        Command::Inspect(args) => print(&args.state_dir, &LocalRequest::Inspect, output).await?,
        Command::Request {
            state,
            peer,
            protocol,
            input,
            file,
        } => {
            let bytes = read(&input, MAX_REQUEST_BYTES).await?;
            let request = LocalRequest::Request {
                peer,
                protocol,
                bytes,
            };
            let bytes = response_bytes(call(&state.state_dir, &request).await?)?;
            fs::write(file, bytes).await?;
        }
        Command::Stream {
            state,
            peer,
            protocol,
        } => stream(&state.state_dir, &LocalRequest::Open { peer, protocol }).await?,
        Command::Publish {
            state,
            topic,
            input,
        } => {
            let bytes = read(&input, MAX_PUBLISH_BYTES).await?;
            print(
                &state.state_dir,
                &LocalRequest::Publish { topic, bytes },
                output,
            )
            .await?;
        }
        Command::Subscribe { state, topic } => subscribe(&state.state_dir, topic, output).await?,
        Command::Announce {
            state,
            topic,
            digest,
        } => {
            let bytes = ContentDigest::from_hex(&digest)?.hex().as_bytes().to_vec();
            print(
                &state.state_dir,
                &LocalRequest::Publish { topic, bytes },
                output,
            )
            .await?;
        }
        Command::Fetch {
            state,
            peer,
            digest,
            file,
        } => fetch(&state.state_dir, peer, &digest, &file).await?,
        Command::Revoke { state, peer } => {
            print(&state.state_dir, &LocalRequest::Revoke { peer }, output).await?;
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
    let mut shutdown = Shutdown::listen()?;
    let cancellation = CancellationToken::new();
    let server_cancellation = cancellation.clone();
    let directory = state_dir.to_owned();
    let mut server =
        tokio::spawn(
            async move { demo::serve(runtime, &directory, demo, server_cancellation).await },
        );
    tokio::select! {
        result = &mut server => Ok(result??),
        () = shutdown.requested() => {
            cancellation.cancel();
            Ok(server.await??)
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
    let response = response_bytes(call(state_dir, &request).await?)?;
    let object = demo::object_payload(&response)?;
    if ContentDigest::of(object) != digest {
        return Err(Error::internal("object content digest mismatch"));
    }

    fs::write(output, object).await?;
    Ok(())
}

async fn open(directory: &Path, request: &LocalRequest) -> Result<UnixStream> {
    let stream = with_deadline(
        CONNECT_TIMEOUT,
        "local peer API connection",
        connect_local(directory, request),
    )
    .await??;
    Ok(stream)
}

async fn call(directory: &Path, request: &LocalRequest) -> Result<LocalReply> {
    reply(&mut open(directory, request).await?).await
}

async fn print(directory: &Path, request: &LocalRequest, output: Output) -> Result<()> {
    output.describe(&call(directory, request).await?)?;
    Ok(())
}

async fn subscribe(directory: &Path, topic: String, output: Output) -> Result<()> {
    let mut stream = open(directory, &LocalRequest::Subscribe { topic }).await?;
    let mut shutdown = Shutdown::listen()?;
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(()),
            value = reply(&mut stream) => output.describe(&value?)?,
        }
    }
}

async fn stream(directory: &Path, request: &LocalRequest) -> Result<()> {
    let mut stream = open(directory, request).await?;
    reply(&mut stream).await?;
    let (mut reader, mut writer) = io::split(Tunnel::new(stream));
    let upload = async {
        io::copy(&mut io::stdin(), &mut writer).await?;
        writer.shutdown().await
    };
    let download = async { io::copy(&mut reader, &mut io::stdout()).await.map(|_| ()) };
    tokio::try_join!(upload, download)?;
    reader.unsplit(writer).finish().await?;
    Ok(())
}

fn response_bytes(reply: LocalReply) -> Result<Vec<u8>> {
    match reply {
        LocalReply::Response { bytes } => Ok(bytes),
        _ => Err(Error::internal(
            "local peer API answered a request without a response",
        )),
    }
}

async fn reply(stream: &mut UnixStream) -> Result<LocalReply> {
    match receive_local(stream).await? {
        LocalReply::Error { message, uncertain } => Err(Error::internal(if uncertain {
            format!("uncertain remote outcome: {message}")
        } else {
            message
        })),
        reply => Ok(reply),
    }
}

pub(crate) async fn read(path: &Path, maximum: usize) -> io::Result<Vec<u8>> {
    let path = path.to_owned();
    task::spawn_blocking(move || read_bounded(File::open(path)?, len_u64(maximum))).await?
}
