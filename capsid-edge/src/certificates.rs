use std::{
    collections::{BTreeSet, HashMap},
    fmt::{self, Formatter},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::SystemTime,
};

use capsid_core::{
    ErrorReport as _, diagnostic,
    sync::{read, write},
};
use capsid_error::{Error, Result};
use capsid_identity::SubjectName;
use rustls::{
    ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};

use crate::upstream::Managed;

const CERTIFICATE: &str = "crt";

const KEY: &str = "key";

type Stamp = Vec<(PathBuf, SystemTime)>;

// The certificates an edge serves: those in the operator's directory, each a
// `NAME.crt` with its chain and a `NAME.key`, both in PEM, which say
// themselves which hosts they are for; and those the leader got from an ACME
// CA. The directory's win.
pub(crate) struct Certificates {
    directory: Option<PathBuf>,
    loaded: RwLock<Loaded>,
    managed: RwLock<HashMap<String, Arc<CertifiedKey>>>,
}

#[derive(Default)]
struct Loaded {
    stamp: Stamp,
    // `*.` and the rest of the name for a wildcard.
    by_name: HashMap<String, Arc<CertifiedKey>>,
}

impl fmt::Debug for Certificates {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Certificates")
            .field("directory", &self.directory)
            .finish_non_exhaustive()
    }
}

impl Certificates {
    pub(crate) fn open(directory: Option<&Path>) -> Result<Arc<Self>> {
        let loaded = match directory {
            Some(directory) => load(directory, stamp(directory)?)?,
            None => Loaded::default(),
        };
        Ok(Arc::new(Self {
            directory: directory.map(Path::to_owned),
            loaded: RwLock::new(loaded),
            managed: RwLock::default(),
        }))
    }

    // Takes in files that changed. If one is broken, what was loaded stays, so
    // a half-written renewal doesn't take the hosts down.
    pub(crate) fn refresh(&self) {
        let Some(directory) = &self.directory else {
            return;
        };
        let refreshed = stamp(directory).and_then(|stamp| {
            if stamp == read(&self.loaded).stamp {
                return Ok(None);
            }
            load(directory, stamp).map(Some)
        });
        match refreshed {
            Ok(Some(loaded)) => *write(&self.loaded) = loaded,
            Ok(None) => {}
            Err(error) => {
                diagnostic::error!("the edge keeps its old certificates: {}", error.report());
            }
        }
    }

    // Takes the ACME certificates the edge holds now. One that doesn't parse
    // is left out, and the rest serve.
    pub(crate) fn manage(&self, managed: &Managed) {
        let mut by_name = HashMap::new();
        for (host, issued) in managed {
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(issued.key.clone()));
            match certified(&issued.chain, key) {
                Ok(certified) => {
                    by_name.insert(host.clone(), Arc::new(certified));
                }
                Err(error) => {
                    diagnostic::error!(
                        "the edge can't serve the certificate of {host}: {}",
                        error.report()
                    );
                }
            }
        }

        *write(&self.managed) = by_name;
    }

    // The names the operator's directory has certificates for.
    pub(crate) fn covered(&self) -> BTreeSet<String> {
        read(&self.loaded).by_name.keys().cloned().collect()
    }

    pub(crate) fn server(self: &Arc<Self>) -> Result<ServerConfig> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| {
                Error::internal("TLS protocol versions are unavailable").with_source(error)
            })?
            .with_no_client_auth()
            .with_cert_resolver(Arc::<Self>::clone(self));
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(config)
    }

    fn find(&self, host: &str) -> Option<Arc<CertifiedKey>> {
        let host = host.to_ascii_lowercase();
        let own = {
            let loaded = read(&self.loaded);
            loaded.by_name.get(&host).cloned().or_else(|| {
                // A wildcard stands for one label.
                let (_, domain) = host.split_once('.')?;
                loaded.by_name.get(&format!("*.{domain}")).cloned()
            })
        };
        own.or_else(|| read(&self.managed).get(&host).cloned())
    }
}

impl ResolvesServerCert for Certificates {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.find(hello.server_name()?)
    }
}

fn certified(chain: &str, key: PrivateKeyDer<'static>) -> Result<CertifiedKey> {
    let chain = capsid_identity::certificates(chain)?;
    CertifiedKey::from_der(chain, key, &aws_lc_rs::default_provider())
        .map_err(|error| Error::invalid("the certificate doesn't fit its key").with_source(error))
}

fn stamp(directory: &Path) -> Result<Stamp> {
    let mut files = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == CERTIFICATE || extension == KEY)
        {
            // Through a link, as tools that renew certificates make them.
            let changed = fs::metadata(&path)?.modified()?;
            files.push((path, changed));
        }
    }

    files.sort_unstable();
    Ok(files)
}

fn load(directory: &Path, stamp: Stamp) -> Result<Loaded> {
    let mut by_name = HashMap::new();
    for (path, _) in &stamp {
        if path
            .extension()
            .is_none_or(|extension| extension != CERTIFICATE)
        {
            continue;
        }

        let chain = fs::read_to_string(path)?;
        let key = capsid_identity::key(&fs::read_to_string(path.with_extension(KEY))?)?;
        let leaf = capsid_identity::certificates(&chain)?
            .into_iter()
            .next()
            .ok_or_else(|| Error::invalid(format!("{} has no certificate", path.display())))?;
        let names = capsid_identity::inspect(leaf.as_ref())?.names;
        let certified = Arc::new(certified(&chain, key).map_err(|error| {
            Error::invalid(format!("{} doesn't fit its key", path.display())).with_source(error)
        })?);
        for name in names {
            if let SubjectName::Dns(name) = name {
                by_name.insert(name.to_ascii_lowercase(), Arc::clone(&certified));
            }
        }
    }

    if by_name.is_empty() {
        return Err(Error::invalid(format!(
            "{} has no certificate for a host; add NAME.crt and NAME.key",
            directory.display()
        )));
    }
    Ok(Loaded { stamp, by_name })
}
