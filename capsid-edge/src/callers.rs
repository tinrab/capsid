use std::time::Instant;

use capsid_core::rates::Buckets;
use capsid_identity::workload::{Expected, verify_token};
use capsid_model::{
    ApiKeyId,
    access::Principal,
    edge::{Access, KEY_PREFIX, Table, TableRoute},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use hyper::{HeaderMap, header};

use crate::refusal::Refusal;

const SCHEME: &str = "bearer ";

pub(crate) struct Caller {
    // What the replica is told.
    pub header: String,

    pub principal: Principal,
}

// Who makes the requests of a route, and how often.
#[derive(Default)]
pub(crate) struct Callers(Buckets<ApiKeyId>);

impl Callers {
    // A credential that let the request in is removed from it, so that a
    // service never sees the keys of those who call it. One that Capsid doesn't
    // know stays on a public route, where it's the service's own.
    pub(crate) fn admit(
        &self,
        table: &Table,
        route: &TableRoute,
        headers: &mut HeaderMap,
        now: UnixMillis,
    ) -> Result<Option<Caller>, Refusal> {
        let caller = match bearer(headers) {
            Some(secret) if secret.starts_with(KEY_PREFIX) => {
                Some(self.key(table, route, &secret, now)?)
            }
            Some(token) => identity(table, route, &token, now),
            None => None,
        };
        if caller.is_some() {
            headers.remove(header::AUTHORIZATION);
        } else if route.access != Access::Public {
            return Err(Refusal::Unauthorized);
        }
        Ok(caller)
    }

    // A key that is wrong, has expired, or belongs to another project or route
    // gets the same answer.
    fn key(
        &self,
        table: &Table,
        route: &TableRoute,
        secret: &str,
        now: UnixMillis,
    ) -> Result<Caller, Refusal> {
        let digest = ContentDigest::of(secret.as_bytes());
        let key = table
            .keys
            .get(digest.hex())
            .filter(|key| {
                key.project == route.project
                    && key.grant.usable(now)
                    && key.grant.opens(&route.name)
            })
            .ok_or(Refusal::Unauthorized)?;
        if let Some(rate) = key.grant.requests_per_minute
            && self
                .0
                .take(&[(key.id, rate.get())], Instant::now())
                .is_err()
        {
            return Err(Refusal::Rate);
        }
        Ok(Caller {
            header: format!("key={}", key.name),
            principal: Principal::ApiKey {
                id: key.id,
                name: key.name.to_string(),
            },
        })
    }

    pub(crate) fn forget_removed(&self, table: &Table) {
        self.0
            .retain(|id| table.keys.values().any(|key| key.id == *id));
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }

    let scheme = value.get(..SCHEME.len())?;
    scheme
        .eq_ignore_ascii_case(SCHEME)
        .then(|| value[SCHEME.len()..].trim().to_owned())
}

// A sandbox of the route's project, with a token made for this host.
fn identity(table: &Table, route: &TableRoute, token: &str, now: UnixMillis) -> Option<Caller> {
    let audience = format!("https://{}", route.host);
    let expected = Expected {
        issuer: None,
        audience: Some(&audience),
    };
    let claims = verify_token(token, &table.identity, &expected, now).ok()?;
    (claims.capsid.project == route.project).then(|| Caller {
        header: format!("instance={}", claims.capsid.instance_name),
        principal: Principal::Guest {
            instance: claims.capsid.instance,
            workload: None,
        },
    })
}
