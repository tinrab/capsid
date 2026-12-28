use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    InstanceId, Valid,
    files::{CreateFileLink, Direction},
    time::UnixMillis,
};
use capsid_store::Scope;

use crate::tokens::{Caller, opener_caller};

pub(crate) struct Create {
    pub caller: Caller,

    pub target: String,

    pub create: Valid<CreateFileLink>,
}

impl Request for Create {
    type Reply = (String, UnixMillis);

    fn run(self, context: Context<'_>) -> Result<(String, UnixMillis)> {
        let root = context.keyring.root()?;
        let instance = context.store.find_instance(&self.target)?;
        Ok(context.store.create_file_link(
            &root,
            &instance,
            self.create,
            self.caller.into(),
            context.wall,
        )?)
    }
}

pub(crate) struct Open {
    pub link: String,

    pub direction: Direction,
}

// Whom a use of the link acts for, and on what.
pub(crate) struct Opened {
    pub caller: Caller,

    pub instance: InstanceId,

    pub path: String,
}

impl Request for Open {
    type Reply = Opened;

    fn run(self, context: Context<'_>) -> Result<Opened> {
        let root = context.keyring.root()?;
        let store = context.store;
        store.set_scope(Scope::All);
        let file = store.open_file_link(&root, &self.link, self.direction, context.wall)?;
        Ok(Opened {
            caller: opener_caller(store, file.opener, file.project, context.wall)?,
            instance: file.instance,
            path: file.path,
        })
    }
}
