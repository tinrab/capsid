use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::Write,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
};

use capsid_attachment::direct::delegated::Delegator;
use capsid_client::{Client, Credentials, DEFAULT_SOCKET, SignIn, ssh};
use capsid_core::{IgnoreNotFound, files::atomic_write, len_u64, units::KIB};
use capsid_error::{Error, Result};
use capsid_host::{atomic_json, lock_file};
use capsid_model::NAME;
use capsid_protocol::{guest, read_bounded};
use clap::Subcommand;
use serde::{Deserialize, Serialize};

use crate::output::{Output, Table};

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
    Guest { socket: PathBuf },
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
            Self::Guest { .. } => Err(Error::invalid(
                "a context can't name the guest API, which the CLI uses by itself in a sandbox",
            )),
        }
    }

    fn description(&self) -> String {
        match self {
            Self::Unix { socket } => format!("unix://{}", socket.display()),
            Self::Ssh { endpoint } => {
                format!("{} [{}]", endpoint.destination, endpoint.socket.display())
            }
            // Credentials for the route to the API name its URL.
            Self::Https { credentials } => {
                let url = Credentials::read(credentials)
                    .ok()
                    .and_then(|read| read.url);
                format!(
                    "{} [{}]",
                    url.as_deref().unwrap_or("https"),
                    credentials.display()
                )
            }
            Self::Guest { socket } => format!("guest API [{}]", socket.display()),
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
            // A sandbox reaches no peer worker.
            Self::Guest { socket } => return Ok(Client::guest(socket.clone())),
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
        #[arg(
            long,
            help = "A credentials file from `capsid token create --credentials`; the context keeps a private copy"
        )]
        credentials: Option<PathBuf>,
        #[arg(long, default_value = DEFAULT_SOCKET)]
        remote_socket: PathBuf,
        #[arg(long, default_value = "capsid")]
        remote_capsid: String,
        #[arg(long)]
        ssh_config: Option<PathBuf>,
        #[arg(
            long,
            help = "Run capsid with sudo on the far side, for a login that isn't root and needs no password for it"
        )]
        sudo: bool,
        #[arg(
            long,
            conflicts_with = "credentials",
            help = "The project requests through this context use unless `--project` names another; a credentials file already fixes its own"
        )]
        default_project: Option<String>,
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
    Ok(NAME.validate(value)?)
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
    let Some(file) = File::open(directory.join("contexts.json")).ignore_not_found()? else {
        return Ok(Config::default());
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
    let _lock = lock_file(&directory.join("contexts.lock"))?;
    let mut config = read(directory)?;
    update(&mut config)?;
    let bytes = serde_json::to_vec_pretty(&config)?;
    if len_u64(bytes.len()) > MAX_CONFIG_BYTES {
        return Err(Error::invalid(format!(
            "context configuration exceeds {} KiB",
            MAX_CONFIG_BYTES / KIB
        )));
    }

    atomic_write(&directory.join("contexts.json"), |file| {
        file.write_all(&bytes)?;
        file.write_all(b"\n")
    })?;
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
    // Inside a sandbox, the local context is the sandbox's guest API.
    if explicit.is_none() && selected == LOCAL && Path::new(guest::SOCKET).exists() {
        return Ok(Selected {
            name: LOCAL.into(),
            endpoint: Endpoint::Guest {
                socket: guest::SOCKET.into(),
            },
            project: None,
        });
    }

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

pub(crate) fn run(command: Command, output: Output) -> Result<ExitCode> {
    let directory = directory()?;
    match command {
        Command::Add {
            name: key,
            endpoint,
            credentials,
            remote_socket,
            remote_capsid,
            ssh_config,
            sudo,
            default_project: project,
        } => {
            let endpoint = match (endpoint, credentials) {
                (_, Some(credentials)) => {
                    name(&key)?;
                    keep_credentials(&directory, &key, &credentials)?
                }
                (Some(endpoint), None) => {
                    parse_endpoint(endpoint, remote_socket, remote_capsid, ssh_config, sudo)?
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
            output.describe(&Inspection {
                name: selected,
                active: selected == config.active,
                endpoint: lookup(&config, selected)?,
                project: config.projects.get(selected).map(String::as_str),
            })?;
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
            let mut table = Table::new("NAME\tACTIVE\tENDPOINT");
            for (key, endpoint) in &contexts {
                table.row(format_args!(
                    "{key}\t{}\t{}",
                    *key == config.active,
                    endpoint.description()
                ));
            }

            output.table(&listing, table)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn parse_endpoint(
    endpoint: String,
    remote_socket: PathBuf,
    remote_capsid: String,
    ssh_config: Option<PathBuf>,
    sudo: bool,
) -> Result<Endpoint> {
    let endpoint = if endpoint.starts_with("ssh://") {
        Endpoint::Ssh {
            endpoint: ssh::Endpoint {
                destination: endpoint,
                socket: remote_socket,
                remote_capsid,
                config: ssh_config.map(fs::canonicalize).transpose()?,
                sudo,
            },
        }
    } else if let Some(socket) = endpoint.strip_prefix("unix://") {
        if ssh_config.is_some()
            || remote_capsid != "capsid"
            || remote_socket != Path::new(DEFAULT_SOCKET)
            || sudo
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
    let path = credentials_path(directory, key)?;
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

// Where context `key` keeps its credentials, in a directory only its owner
// can read.
fn credentials_path(directory: &Path, key: &str) -> Result<PathBuf> {
    let stored = directory.join("credentials");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&stored)?;
    Ok(stored.join(format!("{key}.json")))
}

// Refuses a context a sign-in can't be kept as, before the person signs in.
pub(crate) fn check_sign_in(key: &str) -> Result<()> {
    let directory = directory()?;
    let path = credentials_path(&directory, key)?;
    sign_in_endpoint(&read(&directory)?, key, &path).map(drop)
}

// Whether context `key` is new, once it is one a sign-in can be kept as: not
// a reserved name, and new or already kept at `path`.
fn sign_in_endpoint(config: &Config, key: &str, path: &Path) -> Result<bool> {
    name(key)?;
    if key == LOCAL || key == CREDENTIALS_ENV {
        return Err(Error::invalid(format!(
            "'{key}' is not a context to sign in to; choose another with --context"
        )));
    }

    match config.contexts.get(key) {
        None => Ok(true),
        Some(Endpoint::Https { credentials }) if credentials == path => Ok(false),
        Some(_) => Err(Error::conflict(format!(
            "context {key} has another endpoint; remove it, or sign in with another --context"
        ))),
    }
}

// Keeps credentials as context `key` and makes it active; signing in again, or
// another `cluster up`, replaces the bearer a context holds.
pub(crate) fn keep(key: &str, credentials: &Credentials) -> Result<()> {
    keep_at(&directory()?, key, credentials)
}

fn keep_at(directory: &Path, key: &str, credentials: &Credentials) -> Result<()> {
    let path = credentials_path(directory, key)?;
    change(directory, |config| {
        if sign_in_endpoint(config, key, &path)? {
            config.contexts.insert(
                key.to_owned(),
                Endpoint::Https {
                    credentials: path.clone(),
                },
            );
        }

        // Replaced whole, readable only by its owner.
        atomic_json(&path, credentials)?;
        key.clone_into(&mut config.active);
        Ok(())
    })
}

// The credentials that context `key` keeps, if there is such a context.
pub(crate) fn credentials_of(key: &str) -> Result<Option<Credentials>> {
    let directory = directory()?;
    let path = credentials_path(&directory, key)?;
    if sign_in_endpoint(&read(&directory)?, key, &path)? {
        return Ok(None);
    }
    Ok(Some(Credentials::read(&path)?))
}

// Where `capsid ssh setup` keeps the SSH key of context `key`; its
// certificate sits beside it as `KEY-cert.pub`.
pub(crate) fn ssh_key(key: &str) -> Result<PathBuf> {
    Ok(directory()?.join("ssh").join(key))
}

// The credentials of a context made by `capsid login`, with where they are
// and the provider they sign in through.
pub(crate) fn sign_in_credentials(
    explicit: Option<&str>,
) -> Result<(String, PathBuf, Credentials, SignIn)> {
    let selected = select(explicit, None)?;
    let Endpoint::Https { credentials: path } = selected.endpoint else {
        return Err(Error::invalid(format!(
            "context {} has no sign-in; sign in with capsid login FILE",
            selected.name
        )));
    };
    let credentials = Credentials::read(&path)?;
    let Some(sign_in) = credentials.sign_in.clone() else {
        return Err(Error::invalid(format!(
            "context {} holds a token, not a sign-in",
            selected.name
        )));
    };
    Ok((selected.name, path, credentials, sign_in))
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
    use std::thread;

    use capsid_client::Server;
    use capsid_core::{testing::Result, thread::JoinExt as _};
    use capsid_model::NodeId;

    use super::*;

    #[test]
    fn test_concurrent_context_writers_preserve_each_others_updates() -> Result {
        let root = tempfile::tempdir()?;
        thread::scope(|scope| -> Result<()> {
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
                handle.join_named("context writer")??;
            }
            Ok(())
        })?;
        assert_eq!(read(root.path())?.contexts.len(), 12);
        Ok(())
    }

    #[test]
    fn test_a_sign_in_is_kept_as_the_active_context_and_replaced_by_the_next() -> Result {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir()?;
        let directory = root.path();
        let mut credentials = Credentials::new(
            "ca".into(),
            vec![Server {
                node: NodeId::new(),
                address: "192.0.2.10:7443".into(),
            }],
            Some("capsid_session_first".into()),
            None,
        );
        credentials.sign_in = Some(SignIn {
            provider: Some("corp".into()),
            project: Some("shop".into()),
        });
        keep_at(directory, "corp", &credentials)?;
        let config = read(directory)?;
        assert_eq!(config.active, "corp");
        let Some(Endpoint::Https { credentials: path }) = config.contexts.get("corp") else {
            unreachable!("the sign-in is an HTTPS context");
        };
        assert_eq!(fs::metadata(path)?.permissions().mode() & 0o777, 0o600);
        assert_eq!(Credentials::read(path)?, credentials);

        credentials.token = Some("capsid_session_second".into());
        keep_at(directory, "corp", &credentials)?;
        assert_eq!(
            Credentials::read(path)?.token.as_deref(),
            Some("capsid_session_second")
        );

        add(
            directory,
            "laptop".into(),
            Endpoint::Unix {
                socket: "/run/capsid/api.sock".into(),
            },
            None,
        )?;
        assert!(keep_at(directory, "laptop", &credentials).is_err());
        assert!(keep_at(directory, LOCAL, &credentials).is_err());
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
        let credentials = Credentials::new(
            "certificate".into(),
            vec![Server {
                node: NodeId::new(),
                address: "192.0.2.10:7443".into(),
            }],
            Some("capsid_secret".into()),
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
        Credentials::new(
            "certificate".into(),
            credentials.servers.clone(),
            Some("capsid_other".into()),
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
