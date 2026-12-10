use std::{
    collections::HashMap,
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
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};

const CERTIFICATE: &str = "crt";

const KEY: &str = "key";

type Stamp = Vec<(PathBuf, SystemTime)>;

// The certificates in a directory, each a `NAME.crt` with its chain and a
// `NAME.key`, both in PEM. A certificate says itself which hosts it is for.
pub(crate) struct Certificates {
    directory: PathBuf,
    loaded: RwLock<Loaded>,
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
    pub(crate) fn open(directory: &Path) -> Result<Arc<Self>> {
        let loaded = load(directory, stamp(directory)?)?;
        Ok(Arc::new(Self {
            directory: directory.to_owned(),
            loaded: RwLock::new(loaded),
        }))
    }

    // Takes in files that changed. If one is broken, what was loaded stays, so
    // a half-written renewal doesn't take the hosts down.
    pub(crate) fn refresh(&self) {
        let refreshed = stamp(&self.directory).and_then(|stamp| {
            if stamp == read(&self.loaded).stamp {
                return Ok(None);
            }
            load(&self.directory, stamp).map(Some)
        });
        match refreshed {
            Ok(Some(loaded)) => *write(&self.loaded) = loaded,
            Ok(None) => {}
            Err(error) => {
                diagnostic::error!("the edge keeps its old certificates: {}", error.report());
            }
        }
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
        let loaded = read(&self.loaded);
        loaded.by_name.get(&host).cloned().or_else(|| {
            // A wildcard stands for one label.
            let (_, domain) = host.split_once('.')?;
            loaded.by_name.get(&format!("*.{domain}")).cloned()
        })
    }
}

impl ResolvesServerCert for Certificates {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.find(hello.server_name()?)
    }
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

        let chain = capsid_identity::certificates(&fs::read_to_string(path)?)?;
        let key = capsid_identity::key(&fs::read_to_string(path.with_extension(KEY))?)?;
        let leaf = chain
            .first()
            .ok_or_else(|| Error::invalid(format!("{} has no certificate", path.display())))?;
        let names = capsid_identity::inspect(leaf.as_ref())?.names;
        let certified = CertifiedKey::from_der(chain, key, &aws_lc_rs::default_provider())
            .map_err(|error| {
                Error::invalid(format!("{} doesn't fit its key", path.display())).with_source(error)
            })?;
        let certified = Arc::new(certified);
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
