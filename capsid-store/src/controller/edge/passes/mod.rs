use std::collections::BTreeSet;

use capsid_database::{Resource, Result, records};
use capsid_host::secret::SealingKey;
use capsid_model::{
    PassId, ProjectId,
    access::{Action, Object, ObjectKind, Principal, Subject, Verb},
    edge::{
        Route, covers,
        passes::{Address, Entered, PASS_TTL, PassClaims, TICKET_TTL},
    },
    time::UnixMillis,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::controller::{
    ControllerStore,
    access::Holder,
    edge::{LIST_ALL_ROUTES, may_have},
};

pub const OPEN_ROUTE: Action = Action::new(ObjectKind::Route, Verb::Act);

// `expires_at` is the end of the ticket until an edge takes it, and then the
// end of the pass.
const INSERT_PASS: &str = "
    INSERT INTO route_passes (id, project, ticket_sha256, expires_at, record)
    VALUES (?1, ?2, ?3, ?4, ?5)";

const PASS_BY_TICKET: &str =
    "SELECT record FROM route_passes WHERE ticket_sha256 = ?1 AND expires_at > ?2";

const UPDATE_PASS: &str = "UPDATE route_passes SET expires_at = ?2, record = ?3 WHERE id = ?1";

const LIST_LIVE_PASSES: &str = "SELECT record FROM route_passes WHERE expires_at > ?1 ORDER BY id";

const DELETE_EXPIRED_PASSES: &str = "DELETE FROM route_passes WHERE expires_at <= ?1";

// Who opens an address, as their API request named them.
pub struct Opener {
    pub principal: Principal,

    // `None` for root.
    pub subject: Option<Subject>,

    pub groups: Vec<Subject>,

    pub expires_at: Option<UnixMillis>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pass {
    id: PassId,

    project: ProjectId,

    host: String,

    // Where the browser goes once it has the pass.
    path: String,

    principal: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    subject: Option<Subject>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<Subject>,

    expires_at: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    entered_at: Option<UnixMillis>,
}

impl ControllerStore {
    // The route that takes `path` on `host`, in any project.
    pub fn route_at(&self, host: &str, path: &str) -> Result<Option<Route>> {
        let tx = self.connection.snapshot()?;
        let found = records::list::<Route>(&tx, LIST_ALL_ROUTES, [])?
            .into_iter()
            .filter(|route| route.host == host && covers(&route.spec.path, path))
            .max_by_key(|route| route.spec.path.len());
        match found {
            Some(route) if may_have(&tx, route.project, &route.host)? => Ok(Some(route)),
            _ => Ok(None),
        }
    }

    // Makes the pass that the ticket with this digest is good for, and returns
    // when the ticket ends.
    pub fn create_pass(
        &mut self,
        project: ProjectId,
        address: Address,
        opener: Opener,
        ticket_sha256: &str,
        now: UnixMillis,
    ) -> Result<UnixMillis> {
        let Address { host, path } = address;
        let longest = now + PASS_TTL;
        let pass = Pass {
            id: PassId::new(),
            project,
            host,
            path,
            principal: opener.principal,
            subject: opener.subject,
            groups: opener.groups,
            expires_at: opener
                .expires_at
                .map_or(longest, |expires| expires.min(longest)),
            entered_at: None,
        };
        let until = now + TICKET_TTL;
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXPIRED_PASSES, [now])?;
        records::execute(
            &tx,
            INSERT_PASS,
            params![
                pass.id,
                project,
                ticket_sha256,
                until,
                records::encode(&pass)?
            ],
        )?;
        tx.commit()?;
        Ok(until)
    }

    // Takes a ticket, which works once and on the host it was made for.
    pub fn enter(
        &mut self,
        root: &SealingKey,
        host: &str,
        ticket_sha256: &str,
        now: UnixMillis,
    ) -> Result<Option<Entered>> {
        let found: Option<Pass> = records::get(
            &self.connection,
            PASS_BY_TICKET,
            params![ticket_sha256, now],
        )?;
        let Some(mut pass) = found.filter(|pass| pass.entered_at.is_none() && pass.host == host)
        else {
            return Ok(None);
        };
        if !self.admits(&pass, now)? {
            return Ok(None);
        }

        let signed = self.sign_pass(
            root,
            &PassClaims {
                jti: pass.id,
                aud: pass.host.clone(),
                iat: now.as_secs(),
                exp: pass.expires_at.as_secs(),
                project: pass.project,
                principal: pass.principal.clone(),
            },
        )?;
        pass.entered_at = Some(now);
        let tx = self.connection.write()?;
        records::update(
            &tx,
            UPDATE_PASS,
            params![pass.id, pass.expires_at, records::encode(&pass)?],
            Resource::RoutePass,
            pass.id,
        )?;
        tx.commit()?;
        Ok(Some(Entered {
            pass: signed,
            expires_at: pass.expires_at,
            path: pass.path,
        }))
    }

    // The passes that edges have to refuse before their time is up.
    pub(crate) fn withdrawn_passes(&self, now: UnixMillis) -> Result<BTreeSet<PassId>> {
        let mut withdrawn = BTreeSet::new();
        for pass in records::list::<Pass>(&self.connection, LIST_LIVE_PASSES, [now])? {
            if pass.entered_at.is_some() && !self.admits(&pass, now)? {
                withdrawn.insert(pass.id);
            }
        }
        Ok(withdrawn)
    }

    // Whether the one who opened the address still may. A token that was
    // revoked holds no role, while a person keeps theirs without a session.
    fn admits(&self, pass: &Pass, now: UnixMillis) -> Result<bool> {
        if let Principal::Person { session, .. } = &pass.principal
            && self.live_session(*session, now)?.is_none()
        {
            return Ok(false);
        }

        let holder = pass.subject.as_ref().map(|subject| Holder {
            subject,
            groups: &pass.groups,
        });
        let project = Object::project(pass.project);
        self.holds(holder, OPEN_ROUTE, &project, Some(pass.project), now)
    }
}

#[cfg(test)]
mod tests;
