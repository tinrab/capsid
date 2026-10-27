//! Standalone relay setup and foreground tunnel workflows.

use cell::tunnel::{self, Connector, Credential, Destination, Relay, Target, Tls};
use clap::{Args, Subcommand};
use std::{
    future::Future, io, net::SocketAddr, num::NonZeroU16, path::PathBuf, sync::Arc, time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Args)]
pub struct RelayArgs {
    #[arg(long)]
    state_dir: PathBuf,
    /// Application-facing HTTP(S) address.
    #[arg(long)]
    applications: SocketAddr,
    /// Separate connector registration and control address.
    #[arg(long)]
    connectors: SocketAddr,
    #[arg(long, requires = "key", conflicts_with = "insecure_loopback")]
    certificate: Option<PathBuf>,
    #[arg(long, requires = "certificate")]
    key: Option<PathBuf>,
    /// Permit plaintext only when both listener IPs are loopback.
    #[arg(long)]
    insecure_loopback: bool,
    #[arg(long, default_value_t = 300)]
    idle_seconds: u64,
    /// Per stream, per direction; zero means unlimited.
    #[arg(long, default_value_t = 0)]
    bytes_per_second: u64,
}

#[derive(Args)]
pub struct Connection {
    /// Connector listener, independent of the Cell context and application URL.
    #[arg(long)]
    relay: String,
    /// Private operator-issued connector credential file.
    #[arg(long)]
    credential: PathBuf,
    /// PEM trust roots for an owned relay; defaults to host system roots.
    #[arg(long)]
    ca: Option<PathBuf>,
    /// Explicit local HTTP development with a literal loopback relay IP.
    #[arg(long)]
    insecure_loopback: bool,
}
impl Connection {
    fn connector(&self) -> io::Result<Connector> {
        Connector::new(
            &self.relay,
            self.ca.as_deref(),
            self.insecure_loopback,
            Credential::read(&self.credential)?,
        )
    }
}

#[derive(Subcommand)]
pub enum Commands {
    /// Publish a fixed HTTP destination through an owned relay; stays in foreground.
    Http {
        #[command(flatten)]
        connection: Connection,
        /// HOST:PORT on this invoking machine, resolved locally for each connection.
        #[arg(
            long,
            required_unless_present = "instance",
            conflicts_with = "instance"
        )]
        local: Option<String>,
        /// Instance name or UUID in the selected Cell context.
        #[arg(
            long,
            required_unless_present = "local",
            conflicts_with = "local",
            requires = "port"
        )]
        instance: Option<String>,
        /// Declared guest TCP port; valid only with --instance.
        #[arg(long, requires = "instance")]
        port: Option<NonZeroU16>,
        /// Allow anonymous visitors. Otherwise use the separate visitor credential.
        #[arg(long)]
        public: bool,
        #[arg(long)]
        name: Option<String>,
    },
    /// List the route authorized by this connector credential.
    Ls {
        #[command(flatten)]
        connection: Connection,
        #[arg(long)]
        json: bool,
    },
    /// Inspect route ownership, connectivity, traffic counters, and last error.
    Inspect {
        #[command(flatten)]
        connection: Connection,
        #[arg(long)]
        json: bool,
    },
    /// Stop this route and its streams without stopping the application.
    Stop {
        #[command(flatten)]
        connection: Connection,
        #[arg(long)]
        json: bool,
    },
}

pub async fn serve(args: RelayArgs) -> io::Result<()> {
    let tls = match (args.certificate, args.key) {
        (Some(certificate), Some(key)) => Some(Tls { certificate, key }),
        (None, None) => None,
        _ => {
            return Err(io::Error::other(
                "certificate and key must be supplied together",
            ));
        }
    };
    let relay = Relay {
        state_dir: args.state_dir,
        applications: args.applications,
        connectors: args.connectors,
        tls,
        insecure_loopback: args.insecure_loopback,
        idle_timeout: Duration::from_secs(args.idle_seconds),
        bytes_per_second: args.bytes_per_second,
    };
    let stop = CancellationToken::new();
    until_signal(relay.serve(stop.clone()), stop).await
}

pub async fn run(
    command: Commands,
    context: Option<&str>,
    socket: Option<&std::path::Path>,
) -> io::Result<()> {
    match command {
        Commands::Http {
            connection,
            local,
            instance,
            port,
            public,
            name,
        } => {
            let destination = match (local, instance, port) {
                (Some(address), None, None) => Destination::Local(address),
                (None, Some(instance), Some(port)) => {
                    let selected = crate::context::select(context, socket)?;
                    let label = selected.label();
                    let client = selected.endpoint.client()?;
                    let instance = crate::forward::resolve(&client, &instance, port).await?;
                    eprintln!("Using {label} instance {} port {port}", instance.id);
                    Destination::Instance {
                        client: Arc::new(client),
                        target: Target::Instance {
                            instance: instance.id,
                            port,
                            context: label,
                        },
                    }
                }
                _ => {
                    return Err(io::Error::other(
                        "select exactly one of --local HOST:PORT or --instance INSTANCE --port PORT",
                    ));
                }
            };
            let connector = connection.connector()?;
            let stop = CancellationToken::new();
            until_signal(connector.run(destination, public, name, stop.clone()), stop).await
        }
        Commands::Ls { connection, json } => {
            let routes = connection.connector()?.list().await?;
            if json {
                return crate::print_json(&routes);
            }
            for route in routes {
                show(&route)?;
            }
            Ok(())
        }
        Commands::Inspect { connection, json } => {
            let route = connection.connector()?.inspect().await?;
            if json {
                crate::print_json(&route)
            } else {
                show(&route)
            }
        }
        Commands::Stop { connection, json } => {
            let route = connection.connector()?.stop().await?;
            if json {
                crate::print_json(&route)
            } else {
                show(&route)
            }
        }
    }
}
fn show(status: &tunnel::Status) -> io::Result<()> {
    use std::io::Write as _;
    writeln!(
        crate::output::stdout(),
        "{} {} {} {} streams={} sent={} received={}{}",
        status.id,
        status.endpoint,
        if !status.enabled {
            "stopped"
        } else if status.connected {
            "connected"
        } else {
            "offline"
        },
        if status.public { "public" } else { "private" },
        status.active_streams,
        status.bytes_to_upstream,
        status.bytes_from_upstream,
        status
            .last_error
            .as_ref()
            .map_or(String::new(), |error| format!(" error={error}"))
    )
}
async fn until_signal(
    work: impl Future<Output = io::Result<()>>,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => return result,
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate.recv() => {},
    }
    stop.cancel();
    work.await
}
