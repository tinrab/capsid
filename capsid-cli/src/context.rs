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

use capsid_attachment::direct::delegated::Delegator;
use capsid_error::{Error, Result};
use capsid_client::{Client, Credentials, ssh};
use capsid_protocol::read_bounded;
use clap::Subcommand;
use serde::{Deserialize, Serialize};

use crate::output;

pub(crate) const DEFAULT_SOCKET: &str = "/run/capsid/api.sock";

const CONFIG_VERSION: u32 = 1;

const MAX_CONFIG_BYTES: u64 = 256 * 1024;

const LOCAL: &str = "local";

const CREDENTIALS_ENV: &str = "CAPSID_CREDENTIALS";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Endpoint {
    Unix { socket: PathBuf },
    Ssh { endpoint: ssh::Endpoint },
    Https { credentials: PathBuf },
}

impl Endpoint {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Unix { socket } if socket.is_absolute() => Ok(()),
            Self::Unix { .. } => Err(Error::invalid(
                "a Unix endpoint requires an absolute socket path",
            )),
            Self::Ssh { endpoint } => Ok(endpoint.validate()?),
            Self::Https { credentials } if credentials.is_absolute() => Ok(()),
            Self::Https { .. } => Err(Error::invalid(
                "a credentials endpoint requires an absolute file path",
            )),
        }
    }

    fn description(&self) -> String {
        match self {
            Self::Unix { socket } => format!("unix://{}", socket.display()),
            Self::Ssh { endpoint } => {
                format!("{} [{}]", endpoint.destination, endpoint.socket.display())
            }
            Self::Https { credentials } => format!("https [{}]", credentials.display()),
        }
    }

    pub(crate) fn client(&self) -> Result<Client> {
        match self {
            Self::Unix { socket } => Ok(Client::new(socket.clone())),
            Self::Ssh { endpoint } => Ok(Client::ssh(endpoint.clone())?),
            // The daemon relays attachments for network clients itself.
            Self::Https { credentials } => {
                return Ok(Client::https(&Credentials::read(credentials)?)?);
            }
        }
        .map(|client| client.delegating(Arc::new(Delegator)))
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
    Add {
        name: String,
        #[arg(
            long,
            required_unless_present = "credentials",
            conflicts_with = "credentials"
        )]
        endpoint: Option<String>,
        // A credentials file from `capsid token create --credentials`; the
        // context keeps a private copy.
        #[arg(long)]
        credentials: Option<PathBuf>,
        #[arg(long, default_value = DEFAULT_SOCKET)]
        remote_socket: PathBuf,
        #[arg(long, default_value = "capsid")]
        remote_capsid: String,
        #[arg(long)]
        ssh_config: Option<PathBuf>,
        // The project requests through this context use unless `--project`
        // names another; a credentials file already fixes its own.
        #[arg(long, conflicts_with = "credentials")]
        project: Option<String>,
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    projects: BTreeMap<String, String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            version: CONFIG_VERSION,
            active: LOCAL.into(),
            contexts: BTreeMap::new(),
            projects: BTreeMap::new(),
        }
    }
}

#[derive(Serialize)]
struct Inspection<'a> {
    name: &'a str,
    active: bool,
    endpoint: Endpoint,
    #[serde(skip_serializing_if = "Option::is_none")]
    project: Option<&'a str>,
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
    let value = if let Some(path) = env::var_os("CAPSID_CONFIG_DIR") {
        PathBuf::from(path)
    } else if let Some(path) = env::var_os("XDG_CONFIG_HOME") {
        PathBuf::from(path).join("capsid")
    } else {
        let home = env::var_os("HOME").ok_or_else(|| {
            Error::invalid(
                "set CAPSID_CONFIG_DIR or XDG_CONFIG_HOME to select the context configuration directory",
            )
        })?;
        PathBuf::from(home).join(".config/capsid")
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
            socket: DEFAULT_SOCKET.into(),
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
    pub(crate) project: Option<String>,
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
            project: None,
        });
    }

    // A credentials file in the environment serves CI and the SDK, which keep
    // no contexts.
    if explicit.is_none()
        && let Some(credentials) = env::var_os(CREDENTIALS_ENV)
    {
        let credentials = fs::canonicalize(PathBuf::from(credentials))?;
        return Ok(Selected {
            name: CREDENTIALS_ENV.into(),
            endpoint: Endpoint::Https { credentials },
            project: None,
        });
    }

    let config = read(&directory()?)?;
    let selected = explicit.unwrap_or(&config.active);
    Ok(Selected {
        name: selected.into(),
        endpoint: lookup(&config, selected)?,
        project: config.projects.get(selected).cloned(),
    })
}

// The private copy of a credentials file that a context keeps, which
// `whoami` refreshes when the cluster's API endpoints change. A file named
// by `CAPSID_CREDENTIALS` belongs to its owner and is left alone.
pub(crate) fn kept_credentials(explicit: Option<&str>, socket: Option<&Path>) -> Option<PathBuf> {
    let selected = select(explicit, socket).ok()?;
    match selected.endpoint {
        Endpoint::Https { credentials } if selected.name != CREDENTIALS_ENV => Some(credentials),
        _ => None,
    }
}

pub(crate) fn run(command: Command, json: bool) -> Result<ExitCode> {
    let directory = directory()?;
    match command {
        Command::Add {
            name: key,
            endpoint,
            credentials,
            remote_socket,
            remote_capsid,
            ssh_config,
            project,
        } => {
            let endpoint = match (endpoint, credentials) {
                (_, Some(credentials)) => {
                    name(&key)?;
                    keep_credentials(&directory, &key, &credentials)?
                }
                (Some(endpoint), None) => {
                    parse_endpoint(endpoint, remote_socket, remote_capsid, ssh_config)?
                }
                (None, None) => {
                    return Err(Error::invalid(
                        "a context needs --endpoint or --credentials",
                    ));
                }
            };
            add(&directory, key, endpoint, project)?;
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
            config.projects.remove(&key);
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
                    project: config.projects.get(selected).map(String::as_str),
                },
            )?;
        }
        Command::Ls => {
            let config = read(&directory)?;
            let mut contexts = config.contexts.clone();
            contexts.insert(
                LOCAL.into(),
                Endpoint::Unix {
                    socket: DEFAULT_SOCKET.into(),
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
    remote_capsid: String,
    ssh_config: Option<PathBuf>,
) -> Result<Endpoint> {
    let endpoint = if endpoint.starts_with("ssh://") {
        Endpoint::Ssh {
            endpoint: ssh::Endpoint {
                destination: endpoint,
                socket: remote_socket,
                remote_capsid,
                config: ssh_config.map(fs::canonicalize).transpose()?,
            },
        }
    } else if let Some(socket) = endpoint.strip_prefix("unix://") {
        if ssh_config.is_some()
            || remote_capsid != "capsid"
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

// Copies a credentials file into the configuration directory, readable only by
// its owner.
fn keep_credentials(directory: &Path, key: &str, source: &Path) -> Result<Endpoint> {
    let credentials = Credentials::read(source)?;
    let stored = directory.join("credentials");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&stored)?;
    let path = stored.join(format!("{key}.json"));
    match Credentials::read(&path) {
        Ok(existing) if existing == credentials => {}
        Ok(_) => {
            return Err(Error::conflict(
                "the context already holds other credentials; remove it before replacing them",
            ));
        }
        Err(_) if !path.exists() => credentials.write(&path)?,
        Err(error) => return Err(error.into()),
    }
    Ok(Endpoint::Https { credentials: path })
}

fn add(directory: &Path, key: String, endpoint: Endpoint, project: Option<String>) -> Result<()> {
    name(&key)?;
    if key == LOCAL {
        return Err(Error::invalid(
            "'local' is built in; choose a different context name",
        ));
    }

    change(directory, |config| match config.contexts.get(&key) {
        Some(old) if *old != endpoint || config.projects.get(&key) != project.as_ref() => {
            Err(Error::conflict(
                "context already exists with a different endpoint or project; remove it before replacing it",
            ))
        }
        _ => {
            if let Some(project) = project {
                config.projects.insert(key.clone(), project);
            }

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

    #[test]
    fn test_a_credentials_context_keeps_a_private_copy() -> Result {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir()?;
        let source = root.path().join("team.json");
        let credentials = Credentials::create(
            "certificate".into(),
            vec![capsid_client::Server {
                node: capsid_model::NodeId::new(),
                address: "192.0.2.10:7443".into(),
            }],
            "capsid_secret".into(),
            Some("team-a".into()),
        );
        credentials.write(&source)?;
        let directory = root.path().join("config");
        let endpoint = keep_credentials(&directory, "team", &source)?;
        add(&directory, "team".into(), endpoint.clone(), None)?;
        let Endpoint::Https { credentials: kept } = &endpoint else {
            return Err(Error::internal("expected a credentials endpoint").into());
        };
        assert_eq!(Credentials::read(kept)?, credentials);
        assert_eq!(fs::metadata(kept)?.permissions().mode() & 0o777, 0o600);
        assert_eq!(lookup(&read(&directory)?, "team")?, endpoint);
        // The same file again is accepted; different credentials are not.
        keep_credentials(&directory, "team", &source)?;
        let other = root.path().join("other.json");
        Credentials::create(
            "certificate".into(),
            credentials.servers.clone(),
            "capsid_other".into(),
            None,
        )
        .write(&other)?;
        assert!(keep_credentials(&directory, "team", &other).is_err());
        Ok(())
    }

    #[test]
    fn test_a_context_keeps_the_project_its_requests_default_to() -> Result {
        let root = tempfile::tempdir()?;
        let directory = root.path().join("config");
        let endpoint = Endpoint::Unix {
            socket: root.path().join("api.sock"),
        };
        add(
            &directory,
            "ci".into(),
            endpoint.clone(),
            Some("builds".into()),
        )?;
        add(
            &directory,
            "ci".into(),
            endpoint.clone(),
            Some("builds".into()),
        )?;
        assert!(
            add(
                &directory,
                "ci".into(),
                endpoint.clone(),
                Some("other".into())
            )
            .is_err()
        );
        let config = read(&directory)?;
        assert_eq!(
            config.projects.get("ci").map(String::as_str),
            Some("builds")
        );
        change(&directory, |config| {
            config.contexts.remove("ci");
            config.projects.remove("ci");
            Ok(())
        })?;
        assert!(read(&directory)?.projects.is_empty());
        Ok(())
    }
}
