use std::fs;

use capsid_attachment::{self as attachment, Access, Target};
use capsid_attempt::SupervisorConfig;
use capsid_cluster_registry::placement::require_online_worker;
use capsid_controller::{Context, InstanceUse, Request};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, ObservedState, Runtime,
    access::{Action, ObjectKind, Verb},
    image::State,
};
use capsid_placement::node::Capability;
use capsid_protocol::{ContentDigest, ProcessSettings};
use capsid_runtime::Channel;

use crate::{GuestEndpoint, tokens::Caller};

pub(crate) struct Source {
    pub caller: Caller,

    pub target: String,
}

// Where a commit reads a sandbox's layer from, and the image it extends.
pub(crate) struct Base {
    pub layer: LayerSource,

    pub attempt: AttemptId,

    pub archive: ContentDigest,

    pub reference: Option<String>,

    pub manifest: ContentDigest,

    pub argv: Vec<String>,

    pub process: ProcessSettings,
}

pub(crate) enum LayerSource {
    Local(GuestEndpoint),

    Remote(Target),
}

impl Request for Source {
    type Reply = Base;

    fn instance(&self) -> Option<InstanceUse<'_>> {
        Some(InstanceUse::Lease(&self.target))
    }

    fn run(self, context: Context<'_>) -> Result<Base> {
        let instance = context.store.find_instance(&self.target)?;
        if instance.spec.runtime != Runtime::Firecracker {
            return Err(Error::unsupported(
                "commit takes a Firecracker sandbox; a container's agent cannot see its changes",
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

        let lineage = context.store.lineage(instance.project)?;
        let preparation = context.images.source(&lineage, &instance.spec.image)?;
        let State::Ready { image, .. } = &preparation.state else {
            return Err(Error::internal("an image source is not ready"));
        };
        let archive = preparation.request.archive.clone();
        if fs::metadata(context.root.artifact(&archive))
            .ignore_not_found()?
            .is_none()
        {
            return Err(Error::conflict(
                "the cache no longer holds the source archive of the sandbox's image; pull or import it again",
            ));
        }

        let layer = match instance.worker {
            Some(node) => {
                require_online_worker(
                    context.store,
                    context.root,
                    node,
                    &[Capability::Attachments, Capability::RemoteCopy],
                )?;
                let target = Target {
                    node,
                    instance: instance.id,
                    attempt: instance.attempt,
                };
                attachment::check(context.store, &target, Access::Application, context.wall)?;
                LayerSource::Remote(target)
            }
            None => {
                let config: SupervisorConfig =
                    capsid_host::read_json(&context.root.attempt(instance.attempt).supervisor())?;
                LayerSource::Local(GuestEndpoint {
                    channel: Channel::of(context.root, &config.launch()),
                    attempt: instance.attempt,
                })
            }
        };
        Ok(Base {
            layer,
            attempt: instance.attempt,
            archive,
            reference: preparation.request.reference.clone(),
            manifest: image.manifest.clone(),
            argv: instance.spec.argv.clone(),
            process: instance.spec.process.clone(),
        })
    }
}
