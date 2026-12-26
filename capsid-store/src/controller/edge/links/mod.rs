use std::{collections::BTreeSet, time::Duration};

use capsid_database::{Result, StoreError, records};
use capsid_host::secret::SealingKey;
use capsid_model::{
    Instance, InstanceId, LinkId, ProjectId, Valid,
    access::{Action, Object, ObjectKind, Verb},
    edge::{
        Route, Target,
        links::{CreateLink, DEVTOOLS_SEGMENT, LinkClaims, LinkKind},
    },
    time::UnixMillis,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        edge::{LIST_ROUTES, Opener, may_have},
    },
    scope::Scope,
};

const USE_SCREEN: Action = Action::new(ObjectKind::Instance, Verb::Exec);

// Edges learn of those that were withdrawn, so the leader checks them all.
const MAX_LINKS: u64 = 4096;

const INSERT_LINK: &str =
    "INSERT INTO screen_links (id, project, expires_at, record) VALUES (?1, ?2, ?3, ?4)";

const COUNT_LINKS: &str = "SELECT COUNT(*) FROM screen_links WHERE project = ?1";

const LIST_LIVE_LINKS: &str = "SELECT record FROM screen_links WHERE expires_at > ?1 ORDER BY id";

const DELETE_EXPIRED_LINKS: &str = "DELETE FROM screen_links WHERE expires_at <= ?1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredLink {
    id: LinkId,

    project: ProjectId,

    instance: InstanceId,

    opener: Opener,
}

// Where a link leads, and what lets its holder in.
pub struct MadeLink {
    pub host: String,

    pub path: String,

    pub signed: String,

    pub expires_at: UnixMillis,
}

impl ControllerStore {
    pub fn create_link(
        &mut self,
        root: &SealingKey,
        instance: &Instance,
        create: Valid<CreateLink>,
        opener: Opener,
        now: UnixMillis,
    ) -> Result<MadeLink> {
        let CreateLink {
            kind,
            ttl_ms,
            embed,
        } = create.into_inner();
        let name = &instance.spec.name;
        if !instance.spec.screen {
            return Err(StoreError::conflict(format!(
                "{name} has no screen; `capsid run --screen` says that a sandbox has one"
            )));
        }

        let project = instance.project;
        let route = self.route_to_screens(project)?.ok_or_else(|| {
            StoreError::conflict(
                "the project has no route to its screens; \
                 `capsid route put screens --screens --access people` makes one",
            )
        })?;
        let expires_at = opener.until(now + Duration::from_millis(ttl_ms));
        let id = LinkId::new();
        let signed = self.sign_link(
            root,
            &LinkClaims {
                jti: id,
                aud: route.host.clone(),
                iat: now.as_secs(),
                exp: expires_at.as_secs(),
                project,
                instance: instance.id,
                kind,
                embed,
            },
        )?;
        let link = StoredLink {
            id,
            project,
            instance: instance.id,
            opener,
        };
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXPIRED_LINKS, [now])?;
        records::ensure_capacity(&tx, COUNT_LINKS, [project], MAX_LINKS, || {
            StoreError::quota_exceeded(format!("a project has at most {MAX_LINKS} links at a time"))
        })?;
        records::execute(
            &tx,
            INSERT_LINK,
            params![id, project, expires_at, records::encode(&link)?],
        )?;
        tx.commit()?;

        let screen = format!("{}/{name}", route.spec.path.trim_end_matches('/'));
        Ok(MadeLink {
            host: route.host,
            path: match kind {
                LinkKind::View | LinkKind::Control => screen,
                LinkKind::Devtools => format!("{screen}/{DEVTOOLS_SEGMENT}"),
            },
            signed,
            expires_at,
        })
    }

    fn route_to_screens(&self, project: ProjectId) -> Result<Option<Route>> {
        let scope = Scope::Project(project).glob();
        for route in records::list::<Route>(&self.connection, LIST_ROUTES, [scope])? {
            if route.project == project
                && route.spec.target == Target::Screens
                && may_have(&self.connection, project, &route.host)?
            {
                return Ok(Some(route));
            }
        }
        Ok(None)
    }

    // The links that edges have to refuse before their time is up.
    pub(crate) fn withdrawn_links(&self, now: UnixMillis) -> Result<BTreeSet<LinkId>> {
        let mut withdrawn = BTreeSet::new();
        for link in records::list::<StoredLink>(&self.connection, LIST_LIVE_LINKS, [now])? {
            let instance = Object {
                kind: ObjectKind::Instance,
                id: link.instance.to_string(),
            };
            if !self.admits(&link.opener, USE_SCREEN, &instance, link.project, now)? {
                withdrawn.insert(link.id);
            }
        }
        Ok(withdrawn)
    }
}
