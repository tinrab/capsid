use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    str,
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
    time::Duration,
};

use capsid_attempt::network::is_public;
use capsid_controller::Context;
use capsid_core::throttle::Every;
use capsid_error::{Error, Result};
use capsid_host::secret::Value;
use capsid_issuer::{Admin, Operation};
use capsid_model::{CredentialId, issuer::PostgresUrl, time::UnixMillis};
use capsid_protocol::reason;
use capsid_store::{CredentialStep, CredentialWork};
use zeroize::Zeroizing;

// Database operations at once; each holds a thread and a connection.
const MAX_RUNNING: usize = 8;

// One operation, connection included.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(15);

// How often the leader looks for credentials whose attempt ended.
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

struct Running {
    step: CredentialStep,
    valid_until: Option<UnixMillis>,
    outcome: Receiver<Option<String>>,
}

// Creates, renews, and drops the database users of issued credentials, each
// on a thread of its own, so the control actor never waits on a database.
pub(crate) struct Issuers {
    running: BTreeMap<CredentialId, Running>,
    swept: Every,
}

impl Default for Issuers {
    fn default() -> Self {
        Self {
            running: BTreeMap::new(),
            swept: Every::new(SWEEP_INTERVAL),
        }
    }
}

impl Issuers {
    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        let mut finished = Vec::new();
        for (id, running) in &self.running {
            match running.outcome.try_recv() {
                Ok(error) => finished.push((*id, error)),
                Err(TryRecvError::Disconnected) => {
                    finished.push((*id, Some("the issuer thread stopped".to_owned())));
                }
                Err(TryRecvError::Empty) => {}
            }
        }

        for (id, error) in finished {
            if let Some(running) = self.running.remove(&id) {
                context.store.observe_credential(
                    id,
                    running.step,
                    running.valid_until,
                    error,
                    context.wall,
                )?;
            }
        }

        if self.swept.due() {
            context.store.sweep_credentials(context.wall)?;
        }

        let room = MAX_RUNNING.saturating_sub(self.running.len());
        if room == 0 {
            return Ok(());
        }

        let busy: BTreeSet<CredentialId> = self.running.keys().copied().collect();
        for work in context
            .store
            .credential_work(context.keyring, context.wall, &busy, room)?
        {
            let (sender, outcome) = mpsc::sync_channel(1);
            let (id, step, valid_until) = (work.id, work.step, work.valid_until);
            let spawned = thread::Builder::new().name("issuer".into()).spawn(move || {
                let error = perform(work).err().map(|error| reason::of(&error));
                let _ = sender.send(error);
            });
            // A thread that could not start leaves the work due for the next
            // pass.
            if spawned.is_ok() {
                self.running.insert(
                    id,
                    Running {
                        step,
                        valid_until,
                        outcome,
                    },
                );
            }
        }
        Ok(())
    }
}

fn perform(work: CredentialWork) -> Result<()> {
    let url = PostgresUrl::parse(text(&work.admin, "the issuer's admin secret")?)?;
    let valid_until = || {
        work.valid_until
            .ok_or_else(|| Error::internal("the credential work has no expiry"))
    };
    let operation = match work.step {
        CredentialStep::Issue => {
            let password = work
                .password
                .as_ref()
                .ok_or_else(|| Error::internal("an issue has no password"))?;
            Operation::Issue {
                password: Zeroizing::new(text(password, "the credential's password")?.to_owned()),
                valid_until: valid_until()?,
                username: work.username,
                roles: work.roles,
            }
        }
        CredentialStep::Renew => Operation::Renew {
            valid_until: valid_until()?,
            username: work.username,
        },
        CredentialStep::Revoke => Operation::Revoke {
            username: work.username,
        },
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| Error::internal("issuer runtime failed").with_source(error))?;
    runtime.block_on(async {
        let address = resolve(&url).await?;
        let public = is_public(address.ip())?;
        if !work.policy.allows_issuer(url.host(), url.port(), public) {
            return Err(Error::denied(format!(
                "the project's profile does not let issuers connect to {}:{}",
                url.host(),
                url.port()
            )));
        }

        let admin = Admin {
            address,
            user: url.user(),
            password: Zeroizing::new(url.password()),
            database: url.database(),
        };
        tokio::time::timeout(
            OPERATION_TIMEOUT,
            capsid_issuer::execute(&admin, &operation),
        )
        .await
        .map_err(|_| Error::timed_out("the database did not answer in time"))?
        .map_err(|error| {
            Error::conflict("the issuer's database operation failed").with_source(error)
        })
    })
}

fn text<'a>(value: &'a Value, what: &str) -> Result<&'a str> {
    str::from_utf8(value.expose()).map_err(|_| Error::invalid(format!("{what} is not UTF-8")))
}

// The address the issuer connects to; the destination check and the
// connection both use it, so a second lookup cannot change it.
async fn resolve(url: &PostgresUrl) -> Result<SocketAddr> {
    tokio::net::lookup_host((url.host(), url.port()))
        .await
        .map_err(|error| {
            Error::conflict(format!("could not resolve {}", url.host())).with_source(error)
        })?
        .next()
        .ok_or_else(|| Error::conflict(format!("{} has no address", url.host())))
}
