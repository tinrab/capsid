use capsid_database::Result;
use capsid_model::{
    ProjectId,
    access::{Action, Object, Principal, Subject},
    time::UnixMillis,
};
use serde::{Deserialize, Serialize};

use crate::controller::{ControllerStore, access::Holder};

// Who opens an address or makes a link, as their API request named them.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Opener {
    pub principal: Principal,

    // `None` for root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<Subject>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<Subject>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,
}

impl Opener {
    // What it opens ends with it.
    pub(crate) fn until(&self, longest: UnixMillis) -> UnixMillis {
        self.expires_at
            .map_or(longest, |expires| expires.min(longest))
    }
}

impl ControllerStore {
    // Whether the opener still may. A token that was revoked holds no role,
    // while a person keeps theirs without a session.
    pub(crate) fn admits(
        &self,
        opener: &Opener,
        action: Action,
        object: &Object,
        project: ProjectId,
        now: UnixMillis,
    ) -> Result<bool> {
        if let Principal::Person { session, .. } = &opener.principal
            && self.live_session(*session, now)?.is_none()
        {
            return Ok(false);
        }

        let holder = opener.subject.as_ref().map(|subject| Holder {
            subject,
            groups: &opener.groups,
        });
        self.holds(holder, action, object, Some(project), now)
    }
}
