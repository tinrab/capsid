use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    ProjectId,
    access::{Action, Object, ObjectKind, Verb},
    profile::{Profile, ProfileList, ProfileUpdate},
};

use crate::tokens::Caller;

const READ: Action = Action::new(ObjectKind::Profile, Verb::Read);

const WRITE: Action = Action::new(ObjectKind::Profile, Verb::Write);

// The project that owns the profiles a request names, after checking the caller
// may act on them: a named project, else the caller's own, else the cluster.
pub(crate) fn owner(
    context: &Context<'_>,
    caller: &Caller,
    owner: Option<&str>,
    action: Action,
) -> Result<Option<ProjectId>> {
    let owner = match owner {
        Some(path) => Some(context.store.find_project(path)?.id),
        None => caller.home,
    };
    caller.require(
        context.store,
        action,
        &Object::scope(owner),
        owner,
        context.wall,
    )?;
    Ok(owner)
}

pub(crate) struct List {
    pub caller: Caller,

    pub owner: Option<String>,
}

impl Request for List {
    type Reply = ProfileList;

    // The owner's profiles, with how many of its children use each.
    fn run(self, context: Context<'_>) -> Result<ProfileList> {
        let owner = owner(&context, &self.caller, self.owner.as_deref(), READ)?;
        Ok(context.store.list_profiles(owner)?)
    }
}

pub(crate) struct Get {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: String,
}

impl Request for Get {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        let owner = owner(&context, &self.caller, self.owner.as_deref(), READ)?;
        Ok(context.store.find_profile(owner, &self.name)?)
    }
}

pub(crate) struct Put {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: String,

    pub update: ProfileUpdate,
}

impl Request for Put {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        let owner = owner(&context, &self.caller, self.owner.as_deref(), WRITE)?;
        Ok(context.store.put_profile(owner, &self.name, &self.update)?)
    }
}

pub(crate) struct Remove {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: String,
}

impl Request for Remove {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        let owner = owner(&context, &self.caller, self.owner.as_deref(), WRITE)?;
        Ok(context.store.remove_profile(owner, &self.name)?)
    }
}
