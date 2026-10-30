//! Per-user target selection. A failed target never selects a different daemon.

use crate::{installation, output};
use cell::client::{Client, ssh};
use clap::Subcommand;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub const DEFAULT_SOCKET: &str = "/run/cell/api.sock";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Endpoint {
    Unix { socket: PathBuf },
    Ssh { endpoint: ssh::Endpoint },
}
impl Endpoint {
    fn validate(&self) -> io::Result<()> {
        match self {
            Self::Unix { socket } if socket.is_absolute() => Ok(()),
            Self::Unix { .. } => Err(io::Error::other(
                "Unix endpoint requires an absolute socket path",
            )),
            Self::Ssh { endpoint } => endpoint.validate(),
        }
    }
    pub fn description(&self) -> String {
        match self {
            Self::Unix { socket } => format!("unix://{}", socket.display()),
            Self::Ssh { endpoint } => {
                format!("{} [{}]", endpoint.destination, endpoint.socket.display())
            }
        }
    }
    pub fn client(&self) -> io::Result<Client> {
        match self {
            Self::Unix { socket } => Ok(Client::new(socket.clone())),
            Self::Ssh { endpoint } => Client::ssh(endpoint.clone()),
        }
    }
}

#[derive(Subcommand)]
pub enum Commands {
    /// Save a target without connecting or installing anything on it.
    Add {
        name: String,
        #[arg(long)]
        endpoint: String,
        #[arg(long, default_value = DEFAULT_SOCKET)]
        remote_socket: PathBuf,
        #[arg(long, default_value = "cell")]
        remote_cell: String,
        #[arg(long)]
        ssh_config: Option<PathBuf>,
    },
    /// Select the default target for subsequent API commands.
    Use { name: String },
    /// List saved targets and the active default.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Show one saved target, or the active default.
    Inspect { name: Option<String> },
    /// Remove an inactive saved target.
    Rm { name: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u32,
    active: String,
    contexts: BTreeMap<String, Endpoint>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            version: 1,
            active: "local".into(),
            contexts: BTreeMap::new(),
        }
    }
}

fn name(value: &str) -> io::Result<()> {
    if value.is_empty()
        || value.len() > 63
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    {
        return Err(io::Error::other(
            "context name requires 1..63 letters, digits, '-' or '_'",
        ));
    }
    Ok(())
}
fn directory() -> io::Result<PathBuf> {
    let value = if let Some(path) = env::var_os("CELL_CONFIG_DIR") {
        PathBuf::from(path)
    } else if let Some(path) = env::var_os("XDG_CONFIG_HOME") {
        PathBuf::from(path).join("cell")
    } else {
        PathBuf::from(env::var_os("HOME").ok_or_else(|| io::Error::other("set CELL_CONFIG_DIR or XDG_CONFIG_HOME to select the context configuration directory"))?).join(".config/cell")
    };
    if !value.is_absolute() {
        return Err(io::Error::other(
            "context configuration directory must be absolute",
        ));
    }
    Ok(value)
}

fn read(directory: &Path) -> io::Result<Config> {
    let file = match File::open(directory.join("contexts.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Config::default()),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(256 * 1024 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > 256 * 1024 {
        return Err(io::Error::other("context configuration exceeds 256 KiB"));
    }
    let config: Config = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    if config.version != 1 {
        return Err(io::Error::other(format!(
            "unsupported context configuration version {}",
            config.version
        )));
    }
    name(&config.active)?;
    for (key, endpoint) in &config.contexts {
        name(key)?;
        if key == "local" {
            return Err(io::Error::other("'local' is a built-in context"));
        }
        endpoint.validate()?;
    }
    lookup(&config, &config.active)?;
    Ok(config)
}

fn change(directory: &Path, update: impl FnOnce(&mut Config) -> io::Result<()>) -> io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(directory)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(directory.join("contexts.lock"))?;
    lock.lock()?;
    let mut config = read(directory)?;
    update(&mut config)?;
    let bytes = serde_json::to_vec_pretty(&config).map_err(io::Error::other)?;
    if bytes.len() > 256 * 1024 {
        return Err(io::Error::other("context configuration exceeds 256 KiB"));
    }
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    file.write_all(&bytes)?;
    file.write_all(b"\n")?;
    file.as_file().sync_all()?;
    file.persist(directory.join("contexts.json"))
        .map_err(|error| error.error)?;
    File::open(directory)?.sync_all()
}

fn lookup(config: &Config, selected: &str) -> io::Result<Endpoint> {
    if selected == "local" {
        return Ok(Endpoint::Unix {
            socket: installation::local_socket()?,
        });
    }
    config
        .contexts
        .get(selected)
        .cloned()
        .ok_or_else(|| io::Error::other(format!("context not found: {selected}")))
}

pub struct Selected {
    pub name: String,
    pub endpoint: Endpoint,
}
impl Selected {
    pub fn label(&self) -> String {
        format!("context '{}' ({})", self.name, self.endpoint.description())
    }
}

pub fn select(explicit: Option<&str>, socket: Option<&Path>) -> io::Result<Selected> {
    if let Some(socket) = socket {
        return Ok(Selected {
            name: "explicit-socket".into(),
            endpoint: Endpoint::Unix {
                socket: socket.to_owned(),
            },
        });
    }
    let config = read(&directory()?)?;
    let selected = explicit.unwrap_or(&config.active);
    Ok(Selected {
        name: selected.into(),
        endpoint: lookup(&config, selected)?,
    })
}

pub fn execute(command: Commands) -> io::Result<()> {
    let directory = directory()?;
    match command {
        Commands::Add {
            name: key,
            endpoint,
            remote_socket,
            remote_cell,
            ssh_config,
        } => {
            name(&key)?;
            if key == "local" {
                return Err(io::Error::other(
                    "'local' is built in; choose a different context name",
                ));
            }
            let endpoint = if endpoint.starts_with("ssh://") {
                Endpoint::Ssh {
                    endpoint: ssh::Endpoint {
                        destination: endpoint,
                        socket: remote_socket,
                        remote_cell,
                        config: ssh_config.map(fs::canonicalize).transpose()?,
                    },
                }
            } else if let Some(socket) = endpoint.strip_prefix("unix://") {
                if ssh_config.is_some()
                    || remote_cell != "cell"
                    || remote_socket != Path::new(DEFAULT_SOCKET)
                {
                    return Err(io::Error::other("SSH settings require an SSH endpoint"));
                }
                Endpoint::Unix {
                    socket: socket.into(),
                }
            } else {
                return Err(io::Error::other(
                    "endpoint requires ssh://[user@]host[:port] or unix:///absolute/socket",
                ));
            };
            endpoint.validate()?;
            change(&directory, |config| {
                match config.contexts.get(&key) {
                    Some(old) if old != &endpoint => {
                        return Err(io::Error::other(
                            "context already exists with a different endpoint; remove it before replacing it",
                        ));
                    }
                    _ => {
                        config.contexts.insert(key, endpoint);
                    }
                }
                Ok(())
            })
        }
        Commands::Use { name: key } => change(&directory, |config| {
            lookup(config, &key)?;
            config.active = key;
            Ok(())
        }),
        Commands::Rm { name: key } => change(&directory, |config| {
            if key == "local" || config.active == key {
                return Err(io::Error::other(
                    "cannot remove the built-in or active context; select another context first",
                ));
            }
            config
                .contexts
                .remove(&key)
                .ok_or_else(|| io::Error::other(format!("context not found: {key}")))?;
            Ok(())
        }),
        Commands::Inspect { name } => {
            let config = read(&directory)?;
            let selected = name.unwrap_or(config.active.clone());
            crate::print_json(
                &serde_json::json!({"name":selected,"active":selected==config.active,"endpoint":lookup(&config,&selected)?}),
            )
        }
        Commands::Ls { json } => {
            let config = read(&directory)?;
            let mut values = config.contexts.clone();
            values.insert(
                "local".into(),
                Endpoint::Unix {
                    socket: installation::local_socket()?,
                },
            );
            if json {
                return crate::print_json(
                    &serde_json::json!({"active":config.active,"contexts":values}),
                );
            }
            writeln!(output::stdout(), "NAME\tACTIVE\tENDPOINT")?;
            for (key, endpoint) in values {
                writeln!(
                    output::stdout(),
                    "{key}\t{}\t{}",
                    key == config.active,
                    endpoint.description()
                )?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_context_writers_preserve_each_others_updates() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        std::thread::scope(|scope| -> io::Result<()> {
            let mut handles = Vec::new();
            for n in 0..12 {
                let directory = root.path();
                handles.push(scope.spawn(move || {
                    change(directory, |config| {
                        config.contexts.insert(
                            format!("node{n}"),
                            Endpoint::Unix {
                                socket: format!("/tmp/node{n}.sock").into(),
                            },
                        );
                        Ok(())
                    })
                }));
            }
            for handle in handles {
                handle
                    .join()
                    .map_err(|_| io::Error::other("context writer panicked"))??;
            }
            Ok(())
        })?;
        assert_eq!(read(root.path())?.contexts.len(), 12);
        Ok(())
    }
    #[test]
    fn malformed_configuration_never_becomes_an_empty_local_default() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        fs::write(root.path().join("contexts.json"), "{}")?;
        assert!(read(root.path()).is_err());
        let config = Config {
            active: "missing".into(),
            ..Config::default()
        };
        fs::write(
            root.path().join("contexts.json"),
            serde_json::to_vec(&config)?,
        )?;
        assert!(read(root.path()).is_err());
        Ok(())
    }
}
