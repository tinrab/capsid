use std::{collections::BTreeMap, net::IpAddr, time::Duration};

use capsid_core::units::{DAY_MS, HOUR_MS, MINUTE_MS};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_identity::acme;
use capsid_model::{
    AuthorityEpoch, Valid,
    certificate::{
        AcmeAccount, AcmeSpec, Certificate, CertificateState, EdgeTls, IssuedCertificate,
        RenewalWindow,
    },
    edge::{LOCAL_DOMAIN, within},
    time::{RetryPolicy, UnixMillis},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::controller::{ControllerStore, edge::served_hosts};

const ACCOUNT: &str = "SELECT record, envelope FROM acme_account WHERE id = 1";

const PUT_ACCOUNT: &str = "
    INSERT INTO acme_account (id, record, envelope) VALUES (1, ?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record, envelope = excluded.envelope";

const DELETE_ACCOUNT: &str = "DELETE FROM acme_account";

const LIST_CERTIFICATES: &str = "SELECT record, envelope FROM edge_certificates ORDER BY host";

const CERTIFICATE_BY_HOST: &str = "SELECT record, envelope FROM edge_certificates WHERE host = ?1";

const PUT_CERTIFICATE: &str = "
    INSERT INTO edge_certificates (host, record, envelope) VALUES (?1, ?2, ?3)
    ON CONFLICT(host) DO UPDATE SET record = excluded.record, envelope = excluded.envelope";

const DELETE_CERTIFICATE: &str = "DELETE FROM edge_certificates WHERE host = ?1";

// A host no route has had for this long loses its certificate. Removing and
// making a route again doesn't order anew, which counts against the CA's
// limits.
const UNUSED_MS: u64 = 7 * DAY_MS;

// How stale `used_at` may grow before it is written again.
const USE_GRANULARITY_MS: u64 = HOUR_MS;

const RETRY: RetryPolicy = RetryPolicy {
    initial_ms: MINUTE_MS,
    max_ms: DAY_MS,
};

// How often renewal information is asked for, whatever the CA says.
const MIN_CHECK_MS: u64 = HOUR_MS;

const MAX_CHECK_MS: u64 = DAY_MS;

const NO_EDGE: &str = "no edge takes ACME certificates; start one with --edge-acme";

// The account as stored, without what is sealed.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredAccount {
    directory: String,

    contact: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding_key_id: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    roots: Option<String>,

    // The identity the envelope is sealed for.
    key: Uuid,

    registered: bool,
}

// What the account's envelope holds.
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountSecrets {
    // The CA's account and its key, as `capsid-acme` keeps them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credentials: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    hmac_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    certificate: Certificate,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    chain: Option<String>,

    // Of the chain, which edges ask for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    not_before: Option<UnixMillis>,

    // The ARI identifier of the chain's leaf.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    renewal_id: Option<String>,

    // When to ask the CA for renewal information.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_at: Option<UnixMillis>,

    // The identity the key's envelope is sealed for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<Uuid>,
}

impl Stored {
    fn new(host: String, now: UnixMillis) -> Self {
        Self {
            certificate: Certificate {
                host,
                state: CertificateState::Pending,
                not_after: None,
                renew_at: None,
                next_try_at: None,
                failures: 0,
                error: None,
                used_at: now,
            },
            chain: None,
            digest: None,
            not_before: None,
            renewal_id: None,
            check_at: None,
            key: None,
        }
    }

    // Serving is up to the edges until the certificate expires.
    fn serves(&self, now: UnixMillis) -> bool {
        self.chain.is_some() && self.certificate.not_after.is_some_and(|after| now < after)
    }

    fn due(&self, now: UnixMillis) -> Option<Due> {
        let certificate = &self.certificate;
        if certificate.next_try_at.is_some_and(|next| now < next) {
            return None;
        }

        let host = certificate.host.clone();
        if self.chain.is_none() {
            return Some(Due::Order { host });
        }

        if certificate.renew_at.is_some_and(|at| at.reached_by(now)) {
            return Some(Due::Renew {
                host,
                replaces: self.renewal_id.clone(),
            });
        }

        match (&self.renewal_id, self.check_at) {
            (Some(renewal_id), Some(at)) if at.reached_by(now) => Some(Due::Check {
                host,
                renewal_id: renewal_id.clone(),
            }),
            _ => None,
        }
    }
}

// What the leader's ACME loop does next.
pub struct AcmePlan {
    pub directory: String,

    pub roots: Option<String>,

    pub contact: String,

    pub binding: Option<(String, Zeroizing<String>)>,

    pub credentials: Option<Zeroizing<String>>,

    // Renewals first, then new certificates, then checks of renewal
    // information.
    pub due: Vec<Due>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Due {
    Order {
        host: String,
    },

    // `replaces` names the certificate to the CA that issued it.
    Renew {
        host: String,
        replaces: Option<String>,
    },

    Check {
        host: String,
        renewal_id: String,
    },
}

impl Due {
    pub fn host(&self) -> &str {
        match self {
            Self::Order { host } | Self::Renew { host, .. } | Self::Check { host, .. } => host,
        }
    }

    pub fn renews(&self) -> bool {
        matches!(self, Self::Renew { .. })
    }
}

// How an order ended: the chain with its key in PKCS#8, or why it failed.
pub enum Ordered<'a> {
    Issued { chain: &'a str, key: &'a [u8] },

    Failed(&'a str),
}

// What the CA said about renewing a certificate.
pub enum Renewal {
    Window(RenewalWindow),

    // The CA has no renewal information.
    Unsupported,

    // Asking failed; the renewal time stays and the leader asks again later.
    Failed,
}

// Whether a host can have a certificate from a public CA at all.
fn orderable(host: &str) -> bool {
    host.parse::<IpAddr>().is_err() && !within(host, LOCAL_DOMAIN)
}

// A record and its envelope, as each table keeps them.
type Row<T> = (String, T);

fn decoded<R: DeserializeOwned, T>((record, envelope): Row<T>) -> Result<(R, T)> {
    Ok((records::decode(&record)?, envelope))
}

fn get(connection: &Connection, host: &str) -> Result<Option<(Stored, Option<Vec<u8>>)>> {
    records::row(connection, CERTIFICATE_BY_HOST, [host], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?
    .map(decoded)
    .transpose()
}

fn list(connection: &Connection) -> Result<Vec<(Stored, Option<Vec<u8>>)>> {
    let rows: Vec<Row<Option<Vec<u8>>>> =
        records::rows(connection, LIST_CERTIFICATES, [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    rows.into_iter().map(decoded).collect()
}

fn put(connection: &Connection, stored: &Stored, envelope: Option<&[u8]>) -> Result<()> {
    records::execute(
        connection,
        PUT_CERTIFICATE,
        params![stored.certificate.host, records::encode(stored)?, envelope],
    )?;
    Ok(())
}

fn get_account(connection: &Connection) -> Result<Option<(StoredAccount, Vec<u8>)>> {
    records::row(connection, ACCOUNT, [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?
    .map(decoded)
    .transpose()
}

fn open_account(
    root: &SealingKey,
    authority: AuthorityEpoch,
    account: &StoredAccount,
    envelope: &[u8],
) -> Result<AccountSecrets> {
    let opened = root
        .open(Context::acme_account(authority, account.key)?, envelope)
        .map_err(|error| {
            StoreError::corrupt("the stored ACME account is corrupt").with_source(error)
        })?;
    serde_json::from_slice(opened.expose()).map_err(|error| {
        StoreError::corrupt("the stored ACME account is corrupt").with_source(error)
    })
}

fn seal_account(
    root: &SealingKey,
    authority: AuthorityEpoch,
    account: &StoredAccount,
    secrets: &AccountSecrets,
) -> Result<Vec<u8>> {
    let plaintext = Zeroizing::new(serde_json::to_vec(secrets)?);
    Ok(root.seal(Context::acme_account(authority, account.key)?, &plaintext)?)
}

fn view(account: &StoredAccount) -> AcmeAccount {
    AcmeAccount {
        directory: account.directory.clone(),
        contact: account.contact.clone(),
        binding_key_id: account.binding_key_id.clone(),
        roots: account.roots.is_some(),
        registered: account.registered,
        idle: None,
    }
}

// The digest of each certificate edges may serve, by host.
pub(crate) fn served(connection: &Connection, now: UnixMillis) -> Result<BTreeMap<String, String>> {
    let mut served = BTreeMap::new();
    for (stored, _) in list(connection)? {
        if stored.serves(now)
            && let Some(digest) = stored.digest
        {
            served.insert(stored.certificate.host, digest);
        }
    }
    Ok(served)
}

// A third of the lifetime left, the point a client without renewal
// information renews at.
fn renew_by_lifetime(not_before: UnixMillis, not_after: UnixMillis) -> UnixMillis {
    let lifetime = not_after.as_ms().saturating_sub(not_before.as_ms());
    not_before.after(lifetime / 3 * 2)
}

// A random time in the window, so that many certificates the CA asks to renew
// at once don't all renew together.
fn inside(window: RenewalWindow) -> UnixMillis {
    let span = window.end.as_ms().saturating_sub(window.start.as_ms());
    if span == 0 {
        return window.start;
    }

    let offset = Uuid::new_v4().as_u128() % u128::from(span);
    window
        .start
        .after(u64::try_from(offset).unwrap_or_default())
}

fn clamp_ms(duration: Duration, least: u64, most: u64) -> u64 {
    u64::try_from(duration.as_millis())
        .unwrap_or(most)
        .clamp(least, most)
}

impl ControllerStore {
    pub fn put_acme_account(
        &mut self,
        keyring: &Keyring,
        spec: Valid<AcmeSpec>,
        now: UnixMillis,
    ) -> Result<AcmeAccount> {
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let spec = spec.into_inner();
        let record = StoredAccount {
            directory: spec.directory,
            contact: spec.contact,
            binding_key_id: spec.binding.as_ref().map(|binding| binding.key_id.clone()),
            roots: spec.roots,
            key: Uuid::new_v4(),
            registered: false,
        };
        let secrets = AccountSecrets {
            credentials: None,
            hmac_key: spec.binding.map(|binding| binding.hmac_key),
        };
        let envelope = seal_account(&root, authority, &record, &secrets)?;
        let tx = self.connection.write()?;
        let moved = get_account(&tx)?.is_some_and(|(old, _)| old.directory != record.directory);
        records::execute(
            &tx,
            PUT_ACCOUNT,
            params![records::encode(&record)?, envelope],
        )?;
        // Certificates from the old CA are served until the new one replaces
        // them. Its renewal information and `replaces` know nothing of theirs.
        if moved {
            for (mut stored, envelope) in list(&tx)? {
                if stored.chain.is_some() {
                    stored.certificate.renew_at = Some(now);
                    stored.certificate.next_try_at = None;
                    stored.certificate.failures = 0;
                    stored.renewal_id = None;
                    stored.check_at = None;
                    put(&tx, &stored, envelope.as_deref())?;
                }
            }
        }

        tx.commit()?;
        Ok(view(&record))
    }

    // `edges` are the TLS reports of the edges allowed to serve.
    pub fn get_acme_account(
        &self,
        keyring: &Keyring,
        edges: &[EdgeTls],
    ) -> Result<Option<AcmeAccount>> {
        Ok(get_account(&self.connection)?.map(|(account, _)| {
            let mut view = view(&account);
            if keyring.is_sealed() {
                view.idle = Some("the keyring is sealed".to_owned());
            } else if !edges.iter().any(|edge| edge.acme) {
                view.idle = Some(NO_EDGE.to_owned());
            }
            view
        }))
    }

    pub fn remove_acme_account(&mut self) -> Result<AcmeAccount> {
        let tx = self.connection.write()?;
        let (removed, _) =
            get_account(&tx)?.ok_or_else(|| StoreError::not_found("no ACME account is set"))?;
        records::execute(&tx, DELETE_ACCOUNT, [])?;
        tx.commit()?;
        Ok(view(&removed))
    }

    pub fn list_certificates(&self) -> Result<Vec<Certificate>> {
        Ok(list(&self.connection)?
            .into_iter()
            .map(|(stored, _)| stored.certificate)
            .collect())
    }

    pub fn find_certificate(&self, host: &str) -> Result<Certificate> {
        get(&self.connection, host)?
            .map(|(stored, _)| stored.certificate)
            .ok_or_else(|| StoreError::missing(Resource::Certificate, host))
    }

    pub fn get_certificate_state(&self, host: &str) -> Result<Option<CertificateState>> {
        Ok(get(&self.connection, host)?.map(|(stored, _)| stored.certificate.state))
    }

    // Brings the certificates in line with the routes, and says what is due.
    // `edges` are the TLS reports of the edges allowed to serve. Writes only
    // what changed.
    pub fn plan_acme(
        &mut self,
        keyring: &Keyring,
        edges: &[EdgeTls],
        now: UnixMillis,
    ) -> Result<Option<AcmePlan>> {
        let Some((account, envelope)) = get_account(&self.connection)? else {
            return Ok(None);
        };
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let acme = edges.iter().any(|edge| edge.acme);
        // An edge that takes certificates from the leader needs one for each
        // host that its own directory doesn't cover, whatever the others have.
        let lacks = |host: &str| {
            if acme {
                edges.iter().any(|edge| edge.acme && !edge.covers(host))
            } else {
                !edges.iter().any(|edge| edge.covers(host))
            }
        };
        let wanted: Vec<String> = served_hosts(&self.connection)?
            .into_iter()
            .filter(|host| orderable(host) && lacks(host))
            .collect();

        let tx = self.connection.write()?;
        let mut held: BTreeMap<String, (Stored, Option<Vec<u8>>)> = list(&tx)?
            .into_iter()
            .map(|entry| (entry.0.certificate.host.clone(), entry))
            .collect();
        for host in &wanted {
            if let Some((stored, envelope)) = held.get_mut(host) {
                let used = &mut stored.certificate.used_at;
                if now.as_ms().saturating_sub(used.as_ms()) >= USE_GRANULARITY_MS {
                    *used = now;
                    put(&tx, stored, envelope.as_deref())?;
                }
            } else {
                let stored = Stored::new(host.clone(), now);
                put(&tx, &stored, None)?;
                held.insert(host.clone(), (stored, None));
            }
        }

        held.retain(|host, (stored, _)| {
            let unused = now
                .as_ms()
                .saturating_sub(stored.certificate.used_at.as_ms())
                >= UNUSED_MS;
            !unused || wanted.contains(host)
        });
        let removed: Vec<String> = list(&tx)?
            .into_iter()
            .map(|(stored, _)| stored.certificate.host)
            .filter(|host| !held.contains_key(host))
            .collect();
        for host in &removed {
            records::execute(&tx, DELETE_CERTIFICATE, [host])?;
        }

        let mut due = Vec::new();
        for (stored, envelope) in held.values_mut() {
            if !wanted.contains(&stored.certificate.host) {
                continue;
            }

            if !acme {
                if stored.chain.is_none() && stored.certificate.error.as_deref() != Some(NO_EDGE) {
                    stored.certificate.error = Some(NO_EDGE.to_owned());
                    put(&tx, stored, envelope.as_deref())?;
                }

                continue;
            }

            let Some(next) = stored.due(now) else {
                continue;
            };
            if next.renews() && stored.certificate.state == CertificateState::Ready {
                stored.certificate.state = CertificateState::Renewing;
                put(&tx, stored, envelope.as_deref())?;
            }

            due.push(next);
        }

        tx.commit()?;

        due.sort_by_key(|due| match due {
            Due::Renew { .. } => 0,
            Due::Order { .. } => 1,
            Due::Check { .. } => 2,
        });
        let secrets = open_account(&root, authority, &account, &envelope)?;
        Ok(Some(AcmePlan {
            directory: account.directory,
            roots: account.roots,
            contact: account.contact,
            binding: account
                .binding_key_id
                .zip(secrets.hmac_key)
                .map(|(key_id, hmac_key)| (key_id, Zeroizing::new(hmac_key))),
            credentials: secrets.credentials.map(Zeroizing::new),
            due,
        }))
    }

    // Keeps the account the CA registered, or forgets it when the CA no
    // longer knows it. An account set again since keeps its new self.
    pub fn record_registration(
        &mut self,
        keyring: &Keyring,
        directory: &str,
        credentials: Option<&str>,
    ) -> Result<()> {
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let Some((mut account, envelope)) = get_account(&tx)? else {
            return Ok(());
        };
        if account.directory != directory {
            return Ok(());
        }

        let mut secrets = open_account(&root, authority, &account, &envelope)?;
        secrets.credentials = credentials.map(str::to_owned);
        account.registered = credentials.is_some();
        let envelope = seal_account(&root, authority, &account, &secrets)?;
        records::execute(
            &tx,
            PUT_ACCOUNT,
            params![records::encode(&account)?, envelope],
        )?;
        tx.commit()
    }

    // Ignored when the account has moved to another directory since the
    // order began; the certificate is still due from the new one.
    pub fn record_certificate(
        &mut self,
        keyring: &Keyring,
        directory: &str,
        host: &str,
        ordered: Ordered<'_>,
        now: UnixMillis,
    ) -> Result<()> {
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        if get_account(&tx)?.is_none_or(|(account, _)| account.directory != directory) {
            return Ok(());
        }

        let Some((mut stored, envelope)) = get(&tx, host)? else {
            return Ok(());
        };
        let certificate = &mut stored.certificate;
        let envelope = match ordered {
            Ordered::Issued { chain, key } => {
                let issued = acme::issued(chain)?;
                if !issued.names.iter().any(|name| name == host) {
                    return Err(StoreError::invalid(format!(
                        "the CA issued a certificate that doesn't name {host}"
                    )));
                }

                let id = Uuid::new_v4();
                let sealed = root.seal(Context::tls_key(authority, id)?, key)?;
                certificate.state = CertificateState::Ready;
                certificate.not_after = Some(issued.not_after);
                certificate.renew_at = Some(renew_by_lifetime(issued.not_before, issued.not_after));
                certificate.next_try_at = None;
                certificate.failures = 0;
                certificate.error = None;
                stored.chain = Some(chain.to_owned());
                stored.digest = Some(ContentDigest::of(chain.as_bytes()).hex().to_owned());
                stored.not_before = Some(issued.not_before);
                stored.check_at = issued.renewal_id.as_ref().map(|_| now);
                stored.renewal_id = issued.renewal_id;
                stored.key = Some(id);
                Some(sealed)
            }
            Ordered::Failed(error) => {
                certificate.failures = certificate.failures.saturating_add(1);
                certificate.next_try_at = Some(now.after(RETRY.delay_ms(certificate.failures)));
                certificate.error = Some(error.to_owned());
                certificate.state = if stored.chain.is_some() {
                    CertificateState::Renewing
                } else {
                    CertificateState::Failed
                };
                envelope
            }
        };
        put(&tx, &stored, envelope.as_deref())?;
        tx.commit()
    }

    // Ignored when the certificate is no longer the one `renewal_id` names,
    // as after a renewal or a move to another CA.
    pub fn record_renewal(
        &mut self,
        host: &str,
        renewal_id: &str,
        renewal: Renewal,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let Some((mut stored, envelope)) = get(&tx, host)? else {
            return Ok(());
        };
        if stored.renewal_id.as_deref() != Some(renewal_id) {
            return Ok(());
        }

        match renewal {
            Renewal::Window(window) => {
                let lifetime_end = stored.certificate.not_after.unwrap_or(window.end);
                let within_window = stored
                    .certificate
                    .renew_at
                    .is_some_and(|at| window.start <= at && at <= window.end);
                if !within_window {
                    stored.certificate.renew_at = Some(inside(window).min(lifetime_end));
                }

                stored.check_at =
                    Some(now.after(clamp_ms(window.ask_again, MIN_CHECK_MS, MAX_CHECK_MS)));
            }
            Renewal::Unsupported => stored.check_at = None,
            Renewal::Failed => stored.check_at = Some(now.after(MIN_CHECK_MS)),
        }

        put(&tx, &stored, envelope.as_deref())?;
        tx.commit()
    }

    // The certificate and key of `host` for an edge, if its chain is still
    // the one with `digest`.
    pub fn get_edge_certificate(
        &self,
        keyring: &Keyring,
        host: &str,
        digest: &str,
    ) -> Result<Option<IssuedCertificate>> {
        let Some((stored, Some(envelope))) = get(&self.connection, host)? else {
            return Ok(None);
        };
        let (Some(chain), Some(key)) = (stored.chain, stored.key) else {
            return Ok(None);
        };
        if stored.digest.as_deref() != Some(digest) {
            return Ok(None);
        }

        let authority = self.authority_epoch();
        let opened = keyring
            .root()?
            .open(Context::tls_key(authority, key)?, &envelope)
            .map_err(|error| {
                StoreError::corrupt("the stored certificate key is corrupt").with_source(error)
            })?;
        Ok(Some(IssuedCertificate {
            chain,
            key: opened.expose().to_vec(),
        }))
    }
}

#[cfg(test)]
mod tests;
