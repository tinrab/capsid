use capsid_attachment::{self as attachment, Access, Target};
use capsid_cluster_registry::placement::require_online_worker;
use capsid_controller::{Context, InstanceUse, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    ObservedState, Runtime,
    access::{Action, ObjectKind, Verb},
    image::{Image, version::Origin},
};
use capsid_placement::node::Capability;
use capsid_protocol::ProcessSettings;

use crate::tokens::Caller;

pub(crate) struct Source {
    pub caller: Caller,

    pub target: String,
}

// Where a commit reads a sandbox's layer from, and the image that it goes on.
pub(crate) struct Base {
    pub target: Target,

    pub image: Image,

    pub origin: Origin,

    pub argv: Vec<String>,

    pub process: ProcessSettings,
}

impl Request for Source {
    type Reply = Base;

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<Base> {
        let instance = context.store.find_instance(&self.target)?;
        if !matches!(
            instance.spec.runtime,
            Runtime::Firecracker | Runtime::Gvisor
        ) {
            return Err(Error::unsupported(
                "commit takes a Firecracker or gVisor sandbox; this one's agent cannot see its changes",
            ));
        }

        if !matches!(instance.observed, ObservedState::Running { .. }) {
            return Err(Error::conflict("commit takes a running sandbox"));
        }

        let write = Action::new(ObjectKind::Image, Verb::Write);
        if !self.caller.holds_here(context.store, write, context.wall)? {
            return Err(Error::denied(
                "committing a sandbox needs permission to write images",
            ));
        }

        let target = Target::of(&instance);
        require_online_worker(
            context.root,
            context.store,
            target.node,
            &[Capability::Attachments, Capability::RemoteCopy],
        )?;
        attachment::check(context.store, &target, Access::Application, context.wall)?;
        Ok(Base {
            target,
            image: context.store.find_image_record(&instance.spec.image)?,
            origin: Origin::Commit {
                instance: instance.id,
                name: instance.spec.name.clone(),
            },
            argv: instance.spec.argv.clone(),
            process: instance.spec.process.clone(),
        })
    }
}
