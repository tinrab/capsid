use std::{
    collections::{BTreeSet, VecDeque},
    sync::mpsc::{self, Receiver, Sender, TryRecvError},
    thread,
    time::{Duration, Instant},
};

use capsid_acme::{Binding, Challenges, Directory, Obtained, Window};
use capsid_cluster_registry::placement::edge_tls;
use capsid_controller::Context;
use capsid_core::{ErrorReport, diagnostic, throttle::Every};
use capsid_error::Result;
use capsid_store::{AcmePlan, Due, Ordered, Renewal, RenewalWindow};
use zeroize::Zeroizing;

use crate::runtime;

// Orders at once; each holds a thread.
const MAX_RUNNING: usize = 4;

// Orders started in an hour across the cluster, renewals included, well below
// Let's Encrypt's 300 new orders in three hours for an account.
const MAX_ORDERS_PER_HOUR: usize = 100;

const HOUR: Duration = Duration::from_secs(60 * 60);

// How often the leader brings certificates in line with the routes.
const PLAN_INTERVAL: Duration = Duration::from_secs(2);

enum Done {
    Registered {
        directory: String,
        credentials: std::result::Result<Zeroizing<String>, String>,
    },

    Ordered {
        host: String,
        directory: String,
        obtained: std::result::Result<Obtained, Failure>,
    },

    Checked {
        host: String,
        window: std::result::Result<Option<Window>, String>,
    },
}

struct Failure {
    reason: String,

    // The CA no longer knows the account; the order says nothing about the
    // host.
    missing_account: bool,
}

impl From<capsid_acme::Error> for Failure {
    fn from(error: capsid_acme::Error) -> Self {
        Self {
            missing_account: error.is_missing_account(),
            reason: error.report().to_string(),
        }
    }
}

// Obtains and renews the certificates of the hosts that edges serve, each
// order on a thread of its own, so the control actor never waits on the CA.
pub(crate) struct Certificates {
    running: BTreeSet<String>,
    registering: bool,
    started: VecDeque<Instant>,
    planned: Every,
    sender: Sender<Done>,
    done: Receiver<Done>,
}

impl Default for Certificates {
    fn default() -> Self {
        let (sender, done) = mpsc::channel();
        Self {
            running: BTreeSet::new(),
            registering: false,
            started: VecDeque::new(),
            planned: Every::new(PLAN_INTERVAL),
            sender,
            done,
        }
    }
}

impl Certificates {
    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        loop {
            match self.done.try_recv() {
                Ok(done) => self.record(context, done)?,
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }

        if context.keyring.is_sealed() || !self.planned.due() {
            return Ok(());
        }

        let edges = edge_tls(context.root, context.store)?;
        let Some(plan) = context
            .store
            .acme_plan(context.keyring, &edges, context.wall)?
        else {
            return Ok(());
        };
        self.start(plan, context.challenges);
        Ok(())
    }

    fn record(&mut self, context: &mut Context<'_>, done: Done) -> Result<()> {
        let keyring = context.keyring;
        let store = &mut *context.store;
        let now = context.wall;
        match done {
            Done::Registered {
                directory,
                credentials,
            } => {
                self.registering = false;
                match credentials {
                    Ok(credentials) => {
                        store.record_registration(keyring, &directory, Some(&credentials))?;
                    }
                    Err(reason) => {
                        diagnostic::error!("the ACME CA refused to register the account: {reason}");
                    }
                }
            }
            Done::Ordered {
                host,
                directory,
                obtained,
            } => {
                self.running.remove(&host);
                match obtained {
                    Ok(obtained) => store.record_certificate(
                        keyring,
                        &host,
                        Ordered::Issued {
                            chain: &obtained.chain,
                            key: &obtained.key,
                        },
                        now,
                    )?,
                    Err(failure) if failure.missing_account => {
                        store.record_registration(keyring, &directory, None)?;
                    }
                    Err(failure) => store.record_certificate(
                        keyring,
                        &host,
                        Ordered::Failed(&failure.reason),
                        now,
                    )?,
                }
            }
            Done::Checked { host, window } => {
                self.running.remove(&host);
                let renewal = match window {
                    Ok(Some(window)) => Renewal::Window(RenewalWindow {
                        start: window.start,
                        end: window.end,
                        ask_again: window.ask_again,
                    }),
                    Ok(None) => Renewal::Unsupported,
                    Err(reason) => {
                        diagnostic::warning!("renewal information for {host}: {reason}");
                        Renewal::Failed
                    }
                };
                store.record_renewal(&host, renewal, now)?;
            }
        }
        Ok(())
    }

    fn start(&mut self, plan: AcmePlan, challenges: &Challenges) {
        let directory = Directory {
            url: plan.directory,
            roots: plan.roots,
        };
        let Some(credentials) = plan.credentials else {
            if !self.registering {
                self.register(directory, plan.contact, plan.binding);
            }
            return;
        };

        let hour_ago = Instant::now().checked_sub(HOUR);
        while self
            .started
            .front()
            .is_some_and(|started| hour_ago.is_some_and(|ago| *started < ago))
        {
            self.started.pop_front();
        }

        for due in plan.due {
            if self.running.len() >= MAX_RUNNING {
                break;
            }

            if self.running.contains(due.host()) {
                continue;
            }

            let is_order = matches!(due, Due::Order { .. });
            if is_order && self.started.len() >= MAX_ORDERS_PER_HOUR {
                continue;
            }

            let host = due.host().to_owned();
            let task = Task {
                directory: directory.clone(),
                credentials: credentials.clone(),
                challenges: challenges.clone(),
                due,
            };
            let sender = self.sender.clone();
            let spawned = thread::Builder::new().name("acme".into()).spawn(move || {
                let _ = sender.send(task.run());
            });
            // A thread that could not start leaves the work due for the next
            // pass.
            if spawned.is_ok() {
                self.running.insert(host);
                if is_order {
                    self.started.push_back(Instant::now());
                }
            }
        }
    }

    fn register(
        &mut self,
        directory: Directory,
        contact: String,
        binding: Option<(String, Zeroizing<String>)>,
    ) {
        let sender = self.sender.clone();
        let spawned = thread::Builder::new().name("acme".into()).spawn(move || {
            let binding = binding.map(|(key_id, hmac_key)| Binding { key_id, hmac_key });
            let credentials = runtime::block_on(async {
                Ok(capsid_acme::register(&directory, &contact, binding.as_ref()).await?)
            })
            .map_err(|error| error.report().to_string());
            let _ = sender.send(Done::Registered {
                directory: directory.url,
                credentials,
            });
        });
        self.registering = spawned.is_ok();
    }
}

struct Task {
    directory: Directory,
    credentials: Zeroizing<String>,
    challenges: Challenges,
    due: Due,
}

impl Task {
    fn run(self) -> Done {
        let Self {
            directory,
            credentials,
            challenges,
            due,
        } = self;
        match due {
            Due::Order { host, replaces } => {
                let obtained = runtime::block_on(async {
                    Ok(capsid_acme::order(
                        &directory,
                        &credentials,
                        &host,
                        replaces.as_deref(),
                        &challenges,
                    )
                    .await)
                })
                .map_err(|error| Failure {
                    reason: error.report().to_string(),
                    missing_account: false,
                })
                .and_then(|ordered| ordered.map_err(Failure::from));
                Done::Ordered {
                    host,
                    directory: directory.url,
                    obtained,
                }
            }
            Due::Check { host, renewal_id } => {
                let window = runtime::block_on(async {
                    Ok(capsid_acme::renewal(&directory, &credentials, &renewal_id).await?)
                })
                .map_err(|error| error.report().to_string());
                Done::Checked { host, window }
            }
        }
    }
}
