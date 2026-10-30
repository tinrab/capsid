//! Proxy commands use the invoking host's private identity and listener state.

use crate::{output::JsonFile, peer};
use clap::Subcommand;
use std::{
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
};

#[derive(Subcommand)]
pub enum Commands {
    /// Relay encrypted terminal and file traffic to enrolled workers.
    Relay {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(
            long,
            requires = "advertise",
            conflicts_with = "libp2p_ingress",
            required_unless_present = "libp2p_ingress"
        )]
        listen: Option<SocketAddr>,
        #[arg(long, requires = "listen", conflicts_with = "libp2p_ingress")]
        advertise: Option<SocketAddr>,
        /// Receive encrypted worker traffic through the enrolled peer runtime.
        #[arg(long)]
        libp2p_ingress: bool,
    },
    /// Inspect this host's attachment relay process and control availability.
    RelayStatus {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Retain a new local key and export a public request for operator recovery.
    RecoveryRequest {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,
        /// Abandon a pending key whose certificate expired or was superseded.
        #[arg(long)]
        replace_pending: bool,
    },
    /// Install an operator-issued certificate for this proxy's retained recovery key.
    Recover {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        certificate: PathBuf,
    },
    /// Confirm listener release after a stopped proxy lost its controller connection.
    Release {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Serve a published cluster service through direct authenticated worker connections.
    Serve {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        service: String,
        /// Bind proxy TCP as [IPv4:]HOST_PORT:GUEST_PORT. Guest ports must be declared.
        #[arg(long = "publish", required = true)]
        ports: Vec<cell::ports::PublishedPort>,
    },
    /// Inspect the retained proxy process, route generation, and connections.
    Status {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Enroll empty proxy state with a private proxy-role enrollment file.
    Join {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        enrollment_file: PathBuf,
        /// Select the host peer profile before proxy enrollment.
        #[arg(long)]
        peer_config: Option<PathBuf>,
    },
    /// Verify enrolled proxy credentials against their controller over mTLS.
    Probe {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Rotate a proxy key and certificate while preserving its identity and role.
    Renew {
        #[arg(long)]
        state_dir: PathBuf,
    },
}

pub async fn run(command: Commands) -> io::Result<()> {
    let member = match command {
        Commands::Relay {
            state_dir,
            listen,
            advertise,
            libp2p_ingress,
        } => {
            let connectivity = match (listen, advertise, libp2p_ingress) {
                (Some(listen), Some(advertise), false) => {
                    cell::cluster::proxy::relay::Connectivity::Tcp { listen, advertise }
                }
                (None, None, true) => cell::cluster::proxy::relay::Connectivity::Libp2p,
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "proxy data ingress must select TCP or libp2p",
                    ));
                }
            };
            cell::cluster::proxy::relay::serve(&state_dir, connectivity).await?;
            return Ok(());
        }
        Commands::RelayStatus { state_dir } => {
            return crate::print_json(&cell::cluster::proxy::relay::status(&state_dir)?);
        }
        Commands::RecoveryRequest {
            state_dir,
            output,
            replace_pending,
        } => {
            let file = JsonFile::create(&output)?;
            let request = cell::cluster::proxy::recovery_request(&state_dir, replace_pending)?;
            file.publish(&request)?;
            writeln!(
                crate::output::stdout(),
                "recovery request written: {}",
                output.display()
            )?;
            return Ok(());
        }
        Commands::Recover {
            state_dir,
            certificate,
        } => {
            cell::cluster::proxy::recover(
                &state_dir,
                cell::cluster::RecoveryCertificate::read(&certificate)?,
            )
            .await?
        }
        Commands::Release { state_dir } => {
            cell::cluster::proxy::release(&state_dir).await?;
            return crate::print_json(&serde_json::json!({"released":true}));
        }
        Commands::Serve {
            state_dir,
            service,
            ports,
        } => {
            tokio::task::spawn_blocking(move || {
                cell::cluster::proxy::serve(&state_dir, service, ports)
            })
            .await
            .map_err(io::Error::other)??;
            return Ok(());
        }
        Commands::Status { state_dir } => {
            return crate::print_json(&cell::cluster::proxy::status(&state_dir)?);
        }
        Commands::Join {
            state_dir,
            enrollment_file,
            peer_config,
        } => {
            let config = match peer_config {
                Some(path) => Some(peer::profile(&path).await?),
                None => None,
            };
            cell::cluster::proxy::join(&state_dir, &enrollment_file, config.as_ref()).await?
        }
        Commands::Probe { state_dir } => cell::cluster::proxy::probe(&state_dir).await?,
        Commands::Renew { state_dir } => cell::cluster::proxy::renew(&state_dir).await?,
    };
    crate::print_json(&member)
}
