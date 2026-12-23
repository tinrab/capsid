use std::{
    collections::BTreeMap,
    fs,
    io::{ErrorKind, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use capsid_cluster_protocol::{Call, Route};
use capsid_cluster_registry::{Moment, Registry, Worker};
use capsid_controller::{Context, Request};
use capsid_core::{
    ErrorReport as _, IgnoreNotFound as _, diagnostic,
    files::{atomic_write, private_directory},
    units::KIB,
};
use capsid_edge::Managed;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::read_private, with_deadline};
use capsid_membership::MemberLink;
use capsid_model::{certificate::IssuedCertificate, cluster::WorkerSession, edge::Table};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, watch};

use crate::{dispatch::Caller, polling::current_session};

// A fetch from the leader, so an edge without a leader moves on to the
// certificates it kept.
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

// A chain, its key, and JSON around them.
const MAX_FILE_BYTES: u64 = 64 * KIB;

const SUFFIX: &str = "json";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CertificateRequest {
    pub session: WorkerSession,

    pub ask: Ask,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Ask {
    // The TLS-ALPN-01 challenge the leader holds for a host.
    Challenge { host: String },

    // A host's certificate with the chain of `digest`.
    Certificate { host: String, digest: String },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Answer {
    Challenge {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<Digest>,
    },

    Certificate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        issued: Option<IssuedCertificate>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Digest {
    #[serde(with = "capsid_core::encoding")]
    pub bytes: Vec<u8>,
}

impl Call for CertificateRequest {
    type Reply = Answer;

    fn route(&self) -> Route {
        Route::EdgeCertificate
    }
}

// The leader's side: only an allowed edge that takes ACME certificates is
// answered.
pub(crate) struct Asked {
    pub caller: Caller,

    pub request: CertificateRequest,
}

impl Request for Asked {
    type Reply = Answer;

    fn run(self, context: Context<'_>) -> Result<Answer> {
        let Self { caller, request } = self;
        let mut registry = Registry::load(context.root, context.store)?;
        let (keyring, challenges) = (context.keyring, context.challenges);
        let worker = Worker {
            root: context.root,
            registry: &mut registry,
            store: context.store,
            peer: &caller.peer,
            epoch: caller.epoch,
            now: Moment {
                wall: context.wall,
                boot_ms: capsid_host::boot_time()?.ms,
            },
        };
        worker.execute_edge(request.session, |store, report| {
            if !report.edge_tls.as_ref().is_some_and(|tls| tls.acme) {
                return Err(Error::denied("the edge doesn't take ACME certificates"));
            }

            Ok(match request.ask {
                Ask::Challenge { host } => Answer::Challenge {
                    digest: challenges.answer(&host).map(|bytes| Digest { bytes }),
                },
                Ask::Certificate { host, digest } => Answer::Certificate {
                    issued: store.get_edge_certificate(keyring, &host, &digest)?,
                },
            })
        })
    }
}

// A certificate as an edge keeps it on disk.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Kept {
    host: String,

    digest: String,

    issued: IssuedCertificate,
}

// The edge's side: the certificates it fetched, in memory and in its state
// directory, so it serves them after a restart without a leader.
pub(crate) struct Keeper {
    directory: PathBuf,

    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,

    held: Mutex<BTreeMap<String, String>>,

    managed: watch::Sender<Arc<Managed>>,
}

impl Keeper {
    pub(crate) fn open(
        root: &StateRoot,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        let directory = root.edge_certificates();
        let (held, managed) = load(&directory);
        Self {
            directory,
            link,
            session,
            held: Mutex::new(held),
            managed: watch::Sender::new(Arc::new(managed)),
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Managed>> {
        self.managed.subscribe()
    }

    pub(crate) async fn challenge(&self, host: String) -> Result<Option<Vec<u8>>> {
        match self.ask(Ask::Challenge { host }).await? {
            Answer::Challenge { digest } => Ok(digest.map(|digest| digest.bytes)),
            Answer::Certificate { .. } => {
                Err(Error::internal("the leader answered another question"))
            }
        }
    }

    async fn ask(&self, ask: Ask) -> Result<Answer> {
        let session = current_session(&self.session)?;
        with_deadline(
            FETCH_TIMEOUT,
            "a question to the leader about certificates",
            self.link.call(&CertificateRequest { session, ask }),
        )
        .await?
    }

    pub(crate) async fn sync(&self, table: &Table) -> Result<()> {
        let mut held = self.held.lock().await;
        let mut changed = false;
        let gone: Vec<String> = held
            .keys()
            .filter(|host| !table.certificates.contains_key(*host))
            .cloned()
            .collect();
        for host in gone {
            fs::remove_file(self.path(&host)).ignore_not_found()?;
            held.remove(&host);
            changed = true;
        }

        let mut managed = (**self.managed.borrow()).clone();
        managed.retain(|host, _| held.contains_key(host));
        let mut failed = None;
        for (host, digest) in &table.certificates {
            if held.get(host) == Some(digest) {
                continue;
            }

            let asked = self
                .ask(Ask::Certificate {
                    host: host.clone(),
                    digest: digest.clone(),
                })
                .await;
            let issued = match asked {
                Ok(Answer::Certificate {
                    issued: Some(issued),
                }) => issued,
                // The leader has a newer chain; the next table names it.
                Ok(_) => continue,
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            };
            let kept = Kept {
                host: host.clone(),
                digest: digest.clone(),
                issued,
            };
            if let Err(error) = self.store(&kept) {
                failed = Some(error);
                break;
            }

            held.insert(host.clone(), digest.clone());
            managed.insert(host.clone(), Arc::new(kept.issued));
            changed = true;
        }

        if changed {
            self.managed.send_replace(Arc::new(managed));
        }
        failed.map_or(Ok(()), Err)
    }

    fn path(&self, host: &str) -> PathBuf {
        let name = ContentDigest::of(host.as_bytes());
        self.directory.join(format!("{}.{SUFFIX}", name.hex()))
    }

    fn store(&self, kept: &Kept) -> Result<()> {
        private_directory(&self.directory)?;
        let bytes = serde_json::to_vec(kept)?;
        atomic_write(&self.path(&kept.host), |file| file.write_all(&bytes))?;
        Ok(())
    }
}

// What the edge kept, by host: the digests, and the certificates. A file that
// can't be read is left out and fetched again.
fn load(directory: &Path) -> (BTreeMap<String, String>, Managed) {
    let (mut held, mut managed) = (BTreeMap::new(), Managed::new());
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return (held, managed),
        Err(error) => {
            diagnostic::error!(
                "the edge's kept certificates can't be read: {}",
                error.report()
            );
            return (held, managed);
        }
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|extension| extension != SUFFIX) {
            continue;
        }

        let kept = read_private(&path, MAX_FILE_BYTES)
            .map_err(Error::from)
            .and_then(|bytes| Ok(serde_json::from_slice::<Kept>(&bytes)?));
        match kept {
            Ok(kept) => {
                held.insert(kept.host.clone(), kept.digest);
                managed.insert(kept.host, Arc::new(kept.issued));
            }
            Err(error) => {
                diagnostic::warning!("{} is left out: {}", path.display(), error.report());
            }
        }
    }
    (held, managed)
}
