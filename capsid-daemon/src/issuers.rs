use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, SocketAddr},
    str,
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
    time::{Duration, Instant},
};

use capsid_attempt::network::blocked_networks;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_issuer::{Admin, Operation};
use capsid_model::{CredentialId, issuer::PostgresUrl, time::UnixMillis};
use capsid_protocol::reason;
use capsid_store::{CredentialStep, CredentialWork};
use zeroize::Zeroizing;

use crate::actor::due;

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
#[derive(Default)]
pub(crate) struct Issuers {
    running: BTreeMap<CredentialId, Running>,
    swept: Option<Instant>,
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

        if due(&mut self.swept, SWEEP_INTERVAL) {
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
    let admin = str::from_utf8(work.admin.expose())
        .map_err(|_| Error::invalid("the issuer's admin secret is not UTF-8"))?;
    let url = PostgresUrl::parse(admin)?;
    let operation = match work.step {
        CredentialStep::Issue => Operation::Issue {
            username: work.username,
            password: Zeroizing::new(
                str::from_utf8(
                    work.password
                        .as_ref()
                        .ok_or_else(|| Error::internal("an issue has no password"))?
                        .expose(),
                )
                .map_err(|_| Error::internal("the credential's password is not UTF-8"))?
                .to_owned(),
            ),
            roles: work.roles,
            valid_until: work
                .valid_until
                .ok_or_else(|| Error::internal("an issue has no expiry"))?,
        },
        CredentialStep::Renew => Operation::Renew {
            username: work.username,
            valid_until: work
                .valid_until
                .ok_or_else(|| Error::internal("a renewal has no expiry"))?,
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
        let public = public(address.ip())?;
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

// Whether `address` is outside the ranges no tenant traffic may reach.
fn public(address: IpAddr) -> Result<bool> {
    Ok(match address {
        IpAddr::V4(address) => !blocked_networks()?
            .iter()
            .any(|network| network.contains(&address)),
        IpAddr::V6(address) => match address.to_ipv4_mapped() {
            Some(mapped) => public(IpAddr::V4(mapped))?,
            None => {
                let first = address.segments()[0];
                // Global unicast only: not loopback, unspecified, unique
                // local (fc00::/7), link local (fe80::/10), or multicast.
                (first & 0xe000) == 0x2000
            }
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_addresses_outside_the_blocked_ranges_are_public() -> Result<()> {
        for (address, expected) in [
            ("127.0.0.1", false),
            ("10.1.2.3", false),
            ("169.254.169.254", false),
            ("8.8.8.8", true),
            ("::1", false),
            ("fd00::1", false),
            ("::ffff:10.0.0.1", false),
            ("2001:4860:4860::8888", true),
        ] {
            let parsed: IpAddr = address
                .parse()
                .map_err(|error| Error::invalid("test address").with_source(error))?;
            assert_eq!(public(parsed)?, expected, "{address}");
        }
        Ok(())
    }
}
