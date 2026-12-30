use std::time::Instant;

use capsid_core::{len_u64, units::KIB};
use capsid_database::{Result, StoreError, records};
use capsid_egress::{
    access::{Limits, Policy},
    lease::{Answer, Ask, Credential, Portion, Question, Seen, Terms},
};
use capsid_host::secret::Keyring;
use capsid_model::{
    EgressPolicy, Instance, InstanceId, NodeId, ObservedState, PolicyReference, SecretId,
    SecretName, SecretReference,
    egress::{Left, Status, host::Hostname},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use zeroize::Zeroizing;

use crate::{
    controller::{ControllerStore, egress, gateway_ca, instances, secrets},
    scope::Scope,
};

const USAGE_BY_INSTANCE: &str = "SELECT requests, bytes FROM egress_usage WHERE instance = ?1";

const PUT_USAGE: &str = "
    INSERT INTO egress_usage (instance, requests, bytes) VALUES (?1, ?2, ?3)
    ON CONFLICT(instance) DO UPDATE SET requests = excluded.requests, bytes = excluded.bytes";

const MAX_CREDENTIAL_BYTES: u64 = 16 * KIB;

// What an instance follows now, with the revision of each secret.
struct Followed {
    reference: Option<PolicyReference>,

    policy: Policy,

    secrets: Vec<(SecretName, SecretReference)>,

    // The one under which the gateway stands for hosts with a secret.
    certificate: Option<String>,
}

impl Followed {
    fn read(connection: &Connection, selection: EgressPolicy) -> Result<Self> {
        let certificate = gateway_ca::certificate(connection)?;
        let EgressPolicy::Follows(selected) = selection else {
            return Ok(Self {
                reference: None,
                policy: egress::policy_of(connection, selection)?,
                secrets: Vec::new(),
                certificate,
            });
        };
        let entry = egress::followed(connection, Scope::All, selected.id)?;
        let secrets = entry
            .secrets
            .into_iter()
            .map(|(name, id): (SecretName, SecretId)| Ok((name, secrets::newest(connection, id)?)))
            .collect::<Result<_>>()?;
        Ok(Self {
            reference: Some(entry.reference),
            policy: entry.policy,
            secrets,
            certificate,
        })
    }

    // It changes with anything that the terms are made of.
    fn version(&self) -> Result<ContentDigest> {
        let content = records::encode(&(
            &self.reference,
            &self.policy,
            &self.secrets,
            &self.certificate,
        ))?;
        Ok(ContentDigest::of(content.as_bytes()))
    }
}

fn used(connection: &Connection, instance: InstanceId) -> Result<Portion> {
    let used = records::row(connection, USAGE_BY_INSTANCE, [instance], |row| {
        Ok(Portion {
            requests: row.get(0)?,
            bytes: row.get(1)?,
        })
    })?;
    Ok(used.unwrap_or_default())
}

fn put_usage(connection: &Connection, instance: InstanceId, used: Portion) -> Result<()> {
    records::execute(
        connection,
        PUT_USAGE,
        params![instance, used.requests, used.bytes],
    )?;
    Ok(())
}

fn left(limits: &Limits, used: Portion) -> Left {
    Left {
        requests: limits
            .requests
            .map(|limit| limit.saturating_sub(used.requests)),
        bytes: limits.bytes.map(|limit| limit.saturating_sub(used.bytes)),
    }
}

impl ControllerStore {
    // Answers the helper of an attempt that `node` runs.
    pub fn answer_egress(
        &mut self,
        node: NodeId,
        question: Question,
        keyring: &Keyring,
        now: UnixMillis,
    ) -> Result<Answer> {
        let Question { owner, ask } = question;
        let Some(instance) = instances::get(&self.connection, owner.instance)?
            .filter(|instance| instance.worker == node && instance.attempt == owner.attempt)
        else {
            return Ok(Answer::Ended);
        };
        match ask {
            // A helper does this last, when its attempt may have ended.
            Ask::GiveBack(rest) => {
                self.give_back_egress(&instance, rest)?;
                Ok(Answer::GivenBack)
            }
            _ if instance.observed.ended() || instance.observed == ObservedState::Removed => {
                Ok(Answer::Ended)
            }
            Ask::Lease { known, seen } => self.lease_egress(&instance, known, seen, keyring),
            Ask::Take(wanted) => self.take_egress(&instance, wanted).map(Answer::Taken),
            Ask::Certify { host, request } => self
                .certify_egress(&instance, &host, &request, keyring, now)
                .map(Answer::Certificate),
        }
    }

    fn lease_egress(
        &self,
        instance: &Instance,
        known: Option<ContentDigest>,
        seen: Option<Seen>,
        keyring: &Keyring,
    ) -> Result<Answer> {
        let snapshot = self.connection.snapshot()?;
        let followed = Followed::read(&snapshot, instance.spec.egress)?;
        let version = followed.version()?;
        let terms = if known.as_ref() == Some(&version) {
            None
        } else {
            Some(Box::new(self.terms(followed, keyring)?))
        };
        let unseen = !self.commits().loads().record_egress(
            instance.attempt,
            known,
            seen.map(Status::from),
            Instant::now(),
        );
        Ok(Answer::Lease {
            version,
            terms,
            unseen,
        })
    }

    // A worker gets no certificate for a host that its sandbox has no secret at.
    fn certify_egress(
        &self,
        instance: &Instance,
        host: &Hostname,
        request: &str,
        keyring: &Keyring,
        now: UnixMillis,
    ) -> Result<String> {
        let policy = egress::policy_of(&self.connection, instance.spec.egress)?;
        if !policy.secrets.iter().any(|rule| rule.host == *host) {
            return Err(StoreError::denied(
                "the egress policy has no secret at the host",
            ));
        }
        self.sign_gateway_leaf(keyring, host, request, now)
    }

    fn terms(&self, followed: Followed, keyring: &Keyring) -> Result<Terms> {
        let secrets = followed
            .secrets
            .into_iter()
            .map(|(name, reference)| {
                let value = self.resolve_secret(keyring, Scope::All, reference)?;
                // The gateway says of an empty one that it can't be a header.
                let text = str::from_utf8(value.expose())
                    .ok()
                    .filter(|text| len_u64(text.len()) <= MAX_CREDENTIAL_BYTES)
                    .unwrap_or_default();
                Ok((name, Credential::new(Zeroizing::new(text.to_owned()))))
            })
            .collect::<Result<_>>()?;
        Ok(Terms {
            policy: followed.policy,
            secrets,
            certificate: followed.certificate,
        })
    }

    // What a helper that dies held counts as used, so a limit is never passed.
    fn take_egress(&mut self, instance: &Instance, wanted: Portion) -> Result<Portion> {
        let tx = self.connection.write()?;
        let limits = egress::policy_of(&tx, instance.spec.egress)?.limits;
        let used = used(&tx, instance.id)?;
        let left = left(&limits, used);
        let given = Portion {
            requests: wanted.requests.min(left.requests.unwrap_or(u64::MAX)),
            bytes: wanted.bytes.min(left.bytes.unwrap_or(u64::MAX)),
        };
        put_usage(
            &tx,
            instance.id,
            Portion {
                requests: used.requests.saturating_add(given.requests),
                bytes: used.bytes.saturating_add(given.bytes),
            },
        )?;
        tx.commit()?;
        Ok(given)
    }

    fn give_back_egress(&mut self, instance: &Instance, rest: Portion) -> Result<()> {
        let tx = self.connection.write()?;
        let used = used(&tx, instance.id)?;
        put_usage(
            &tx,
            instance.id,
            Portion {
                requests: used.requests.saturating_sub(rest.requests),
                bytes: used.bytes.saturating_sub(rest.bytes),
            },
        )?;
        tx.commit()
    }

    // Whether the helper of the current attempt has what the instance may reach
    // now.
    pub(crate) fn follows_newest_egress(&self, instance: &Instance) -> Result<bool> {
        if !instance.spec.egress.is_governed() {
            return Ok(true);
        }

        let snapshot = self.connection.snapshot()?;
        let version = Followed::read(&snapshot, instance.spec.egress)?.version()?;
        Ok(self.commits().loads().egress_terms(instance.attempt) == Some(version))
    }

    // What the current attempt reached, as its worker last told this leader.
    pub fn egress_status(&self, instance: &Instance) -> Result<Status> {
        let snapshot = self.connection.snapshot()?;
        let policy = egress::policy_of(&snapshot, instance.spec.egress)?;
        let mut status = self
            .commits()
            .loads()
            .egress(instance.attempt)
            .unwrap_or_default();
        if let EgressPolicy::Follows(selected) = instance.spec.egress {
            status.policy = Some(egress::followed(&snapshot, Scope::All, selected.id)?.reference);
        }

        if policy.limits.are_counted() {
            status.left = Some(left(&policy.limits, used(&snapshot, instance.id)?));
        }
        Ok(status)
    }
}
