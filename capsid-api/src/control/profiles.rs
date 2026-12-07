use std::collections::BTreeMap;

use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::profile::{Profile, ProfileList, ProfileUpdate};

pub(crate) struct List;

impl Request for List {
    type Reply = ProfileList;

    fn run(self, context: Context<'_>) -> Result<ProfileList> {
        let mut projects: BTreeMap<String, u64> = BTreeMap::new();
        for project in context.store.list_projects()? {
            *projects.entry(project.profile).or_default() += 1;
        }

        Ok(ProfileList {
            profiles: context.store.list_profiles()?,
            projects,
        })
    }
}

pub(crate) struct Get {
    pub name: String,
}

impl Request for Get {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        Ok(context.store.find_profile(&self.name)?)
    }
}

pub(crate) struct Put {
    pub name: String,

    pub update: ProfileUpdate,
}

impl Request for Put {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        Ok(context.store.put_profile(&self.name, &self.update)?)
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = Profile;

    fn run(self, context: Context<'_>) -> Result<Profile> {
        Ok(context.store.remove_profile(&self.name)?)
    }
}
