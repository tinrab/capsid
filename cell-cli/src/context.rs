use std::{
    collections::BTreeMap,
    env,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
};

use cell::{
    cluster::Delegator,
    error::{Error, Result},
};
use cell_client::{Client, ssh};
use cell_protocol::read_bounded;
use clap::Subcommand;
use serde::{Deserialize, Serialize};

use crate::{installation, output};

pub(crate) const DEFAULT_SOCKET: &str = "/run/cell/api.sock";

const CONFIG_VERSION: u32 = 1;

const MAX_CONFIG_BYTES: u64 = 256 * 1024;

const LOCAL: &str = "local";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Endpoint {
    Unix { socket: PathBuf },
    Ssh { endpoint: ssh::Endpoint },
}

impl Endpoint {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Unix { socket } if socket.is_absolute() => Ok(()),
            Self::Unix { .. } => Err(Error::invalid(
                "a Unix endpoint requires an absolute socket path",
            )),
            Self::Ssh { endpoint } => Ok(endpoint.validate()?),
        }
    }

    fn description(&self) -> String {
        match self {
            Self::Unix { socket } => format!("unix://{}", socket.display()),
            Self::Ssh { endpoint } => {
                format!("{} [{}]", endpoint.destination, endpoint.socket.display())
            }
        }
    }

    pub(crate) fn client(&self) -> Result<Client> {
        match self {
            Self::Unix { socket } => Ok(Client::new(socket.clone())),
            Self::Ssh { endpoint } => Ok(Client::ssh(endpoint.clone())?),
        }
        .map(|client| client.delegating(Arc::new(Delegator)))
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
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

    Use {
        name: String,
    },

    Ls,

    Inspect {
        name: Option<String>,
    },

    Rm {
        name: String,
    },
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
            version: CONFIG_VERSION,
            active: LOCAL.into(),
            contexts: BTreeMap::new(),
        }
    }
}

#[derive(Serialize)]
struct Inspection<'a> {
    name: &'a str,
    active: bool,
    endpoint: Endpoint,
}

#[derive(Serialize)]
struct Listing<'a> {
    active: &'a str,
    contexts: &'a BTreeMap<String, Endpoint>,
}

fn name(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 63
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    {
        return Err(Error::invalid(
            "context name requires 1..63 letters, digits, '-' or '_'",
        ));
    }
    Ok(())
}

fn directory() -> Result<PathBuf> {
    let value = if let Some(path) = env::var_os("CELL_CONFIG_DIR") {
        PathBuf::from(path)
    } else if let Some(path) = env::var_os("XDG_CONFIG_HOME") {
        PathBuf::from(path).join("cell")
    } else {
        let home = env::var_os("HOME").ok_or_else(|| {
            Error::invalid(
                "set CELL_CONFIG_DIR or XDG_CONFIG_HOME to select the context configuration directory",
            )
        })?;
        PathBuf::from(home).join(".config/cell")
    };
    if !value.is_absolute() {
        return Err(Error::invalid(
            "context configuration directory must be absolute",
        ));
    }
    Ok(value)
}

fn read(directory: &Path) -> Result<Config> {
    let file = match File::open(directory.join("contexts.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Config::default()),
        Err(error) => return Err(error.into()),
    };
    let bytes = read_bounded(file, MAX_CONFIG_BYTES)?;
    let config: Config = serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid context configuration").with_source(error))?;
    if config.version != CONFIG_VERSION {
        return Err(Error::unsupported(format!(
            "unsupported context configuration version {}",
            config.version
        )));
    }

    name(&config.active)?;
    for (key, endpoint) in &config.contexts {
        name(key)?;
        if key == LOCAL {
            return Err(Error::invalid("'local' is a built-in context"));
        }

        endpoint.validate()?;
    }

    lookup(&config, &config.active)?;
    Ok(config)
}

fn change(directory: &Path, update: impl FnOnce(&mut Config) -> Result<()>) -> Result<()> {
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
    let bytes = serde_json::to_vec_pretty(&config)?;
    if bytes.len() as u64 > MAX_CONFIG_BYTES {
        return Err(Error::invalid("context configuration exceeds 256 KiB"));
    }

    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    file.write_all(&bytes)?;
    file.write_all(b"\n")?;
    file.as_file().sync_all()?;
    file.persist(directory.join("contexts.json"))
        .map_err(|error| error.error)?;
    File::open(directory)?.sync_all()?;
    Ok(())
}

fn lookup(config: &Config, selected: &str) -> Result<Endpoint> {
    if selected == LOCAL {
        return Ok(Endpoint::Unix {
            socket: installation::local_socket()?,
        });
    }
    config
        .contexts
        .get(selected)
        .cloned()
        .ok_or_else(|| Error::not_found(format!("context not found: {selected}")))
}

pub(crate) struct Selected {
    pub(crate) name: String,
    pub(crate) endpoint: Endpoint,
}

impl Selected {
    pub(crate) fn label(&self) -> String {
        format!("context '{}' ({})", self.name, self.endpoint.description())
    }
}

pub(crate) fn select(explicit: Option<&str>, socket: Option<&Path>) -> Result<Selected> {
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

pub(crate) fn run(command: Command, json: bool) -> Result<ExitCode> {
    let directory = directory()?;
    match command {
        Command::Add {
            name: key,
            endpoint,
            remote_socket,
            remote_cell,
            ssh_config,
        } => {
            let endpoint = parse_endpoint(endpoint, remote_socket, remote_cell, ssh_config)?;
            add(&directory, key, endpoint)?;
        }
        Command::Use { name: key } => change(&directory, |config| {
            lookup(config, &key)?;
            config.active = key;
            Ok(())
        })?,
        Command::Rm { name: key } => change(&directory, |config| {
            if key == LOCAL || config.active == key {
                return Err(Error::conflict(
                    "cannot remove the built-in or active context; select another context first",
                ));
            }

            config
                .contexts
                .remove(&key)
                .ok_or_else(|| Error::not_found(format!("context not found: {key}")))?;
            Ok(())
        })?,
        Command::Inspect { name } => {
            let config = read(&directory)?;
            let selected = name.as_deref().unwrap_or(&config.active);
            output::describe(
                json,
                &Inspection {
                    name: selected,
                    active: selected == config.active,
                    endpoint: lookup(&config, selected)?,
                },
            )?;
        }
        Command::Ls => {
            let config = read(&directory)?;
            let mut contexts = config.contexts.clone();
            contexts.insert(
                LOCAL.into(),
                Endpoint::Unix {
                    socket: installation::local_socket()?,
                },
            );
            let listing = Listing {
                active: &config.active,
                contexts: &contexts,
            };
            output::show(json, &listing, |out| {
                writeln!(out, "NAME\tACTIVE\tENDPOINT")?;
                for (key, endpoint) in &contexts {
                    writeln!(
                        out,
                        "{key}\t{}\t{}",
                        *key == config.active,
                        endpoint.description()
                    )?;
                }
                Ok(())
            })?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn parse_endpoint(
    endpoint: String,
    remote_socket: PathBuf,
    remote_cell: String,
    ssh_config: Option<PathBuf>,
) -> Result<Endpoint> {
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
            return Err(Error::invalid("SSH settings require an SSH endpoint"));
        }
        Endpoint::Unix {
            socket: socket.into(),
        }
    } else {
        return Err(Error::invalid(
            "endpoint requires ssh://[user@]host[:port] or unix:///absolute/socket",
        ));
    };
    endpoint.validate()?;
    Ok(endpoint)
}

fn add(directory: &Path, key: String, endpoint: Endpoint) -> Result<()> {
    name(&key)?;
    if key == LOCAL {
        return Err(Error::invalid(
            "'local' is built in; choose a different context name",
        ));
    }

    change(directory, |config| match config.contexts.get(&key) {
        Some(old) if *old != endpoint => Err(Error::conflict(
            "context already exists with a different endpoint; remove it before replacing it",
        )),
        _ => {
            config.contexts.insert(key, endpoint);
            Ok(())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_concurrent_context_writers_preserve_each_others_updates() -> Result {
        let root = tempfile::tempdir()?;
        std::thread::scope(|scope| -> Result<()> {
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
                    .map_err(|_| Error::internal("context writer panicked"))??;
            }
            Ok(())
        })?;
        assert_eq!(read(root.path())?.contexts.len(), 12);
        Ok(())
    }

    #[test]
    fn test_malformed_configuration_never_becomes_an_empty_local_default() -> Result {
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
