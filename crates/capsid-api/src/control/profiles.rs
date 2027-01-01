use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    Name,
    access::{Action, ObjectKind, Verb},
    profile::{Profile, ProfileList, ProfileUpdate},
};

use crate::{control::projects::owner_for, tokens::Caller};

const READ: Action = Action::new(ObjectKind::Profile, Verb::Read);

const WRITE: Action = Action::new(ObjectKind::Profile, Verb::Write);

pub(crate) struct List {
    pub caller: Caller,

    pub owner: Option<String>,
}

impl Request for List {
    type Reply = ProfileList;

    // The owner's profiles, with how many of its children use each.
    fn run(self, context: Context<'_>) -> Result<ProfileList> {
        let owner = owner_for(&context, &self.caller, self.owner.as_deref(), READ)?;
        Ok(context.store.list_profiles(owner)?)
    }
}

pub(crate) struct Get {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: Name,
}

impl Request for Get {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        let owner = owner_for(&context, &self.caller, self.owner.as_deref(), READ)?;
        Ok(context.store.find_profile(owner, self.name.as_str())?)
    }
}

pub(crate) struct Put {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: Name,

    pub update: ProfileUpdate,
}

impl Request for Put {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        let owner = owner_for(&context, &self.caller, self.owner.as_deref(), WRITE)?;
        Ok(context.store.put_profile(owner, &self.name, &self.update)?)
    }
}

pub(crate) struct Remove {
    pub caller: Caller,

    pub owner: Option<String>,

    pub name: Name,
}

impl Request for Remove {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        let owner = owner_for(&context, &self.caller, self.owner.as_deref(), WRITE)?;
        Ok(context.store.remove_profile(owner, self.name.as_str())?)
    }
}
