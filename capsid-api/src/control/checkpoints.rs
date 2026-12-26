use capsid_cluster_registry::placement::restore_candidates;
use capsid_controller::{Context, Request};
use capsid_core::range;
use capsid_database::records::Page;
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, IdempotentRequest, InstanceSpec, ObservedState, OperationKind, RequestId, Valid,
    api::Creation,
    checkpoint::{self, Checkpoint, ForkRequest, RestoreReply, State},
    private_network::Attachment,
};
use capsid_store::{ControllerStore, NewInstance, PoolAccess};
use capsid_worker as worker;

pub(crate) struct Create {
    pub request: checkpoint::CreateRequest,
}

impl Request for Create {
    type Reply = Checkpoint;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        let store = &mut *context.store;
        if let Some(record) = store.replay_create_checkpoint(&self.request)? {
            return Ok(record);
        }

        let instance = store.find_instance(&self.request.instance)?;
        store.pool_access(instance.id, PoolAccess::Lifecycle)?;
        if store.management_busy(instance.id)? {
            return Err(Error::conflict(
                "instance is owned by a file-management operation",
            ));
        }
        Ok(store.create_checkpoint(&self.request, context.wall)?)
    }
}

pub(crate) struct List {
    pub after: Option<String>,
}

impl Request for List {
    type Reply = Page<Checkpoint>;

    fn run(self, context: Context<'_>) -> Result<Page<Checkpoint>> {
        Ok(context.store.page_checkpoints(self.after.as_deref())?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context.store.find_checkpoint(&self.target)?)
    }
}

pub(crate) struct Restore {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Restore {
    type Reply = RestoreReply;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<RestoreReply> {
        let (target, request) = (self.target, self.request.request_id);
        let checkpoint = context.store.checkpoint_restore_target(&target, request)?;
        let instance = context.store.find_instance(checkpoint.instance)?;
        if let Some(operation) =
            context
                .store
                .get_operation_for_request(request, instance.id, OperationKind::Start)?
        {
            let checkpoint = context
                .store
                .restore_checkpoint(&target, request, context.wall)?;
            return Ok(RestoreReply {
                checkpoint,
                operation,
            });
        }

        if context.store.management_busy(instance.id)?
            || context.store.checkpoint_busy(instance.id)?
        {
            return Err(Error::conflict(
                "instance is owned by another lifecycle operation",
            ));
        }

        if instance.desired != DesiredState::Stopped || !context.store.restart_ready(&instance)? {
            return Err(Error::conflict(
                "restore requires a stopped instance with confirmed VMM termination",
            ));
        }

        let checkpoint = context
            .store
            .restore_checkpoint(&target, request, context.wall)?;
        let operation = context
            .store
            .get_operation_for_request(request, instance.id, OperationKind::Start)?
            .ok_or_else(|| Error::internal("accepted restore is missing its lifecycle receipt"))?;
        Ok(RestoreReply {
            checkpoint,
            operation,
        })
    }
}

// As many as a pool has members.
const MAX_FORKS: usize = 256;

pub(crate) struct Fork {
    pub target: String,

    pub request: ForkRequest,
}

impl Request for Fork {
    type Reply = Vec<Creation>;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Vec<Creation>> {
        let ForkRequest {
            request_id,
            names,
            placement,
            network,
            queued,
        } = self.request;
        range::check(
            "the number of forks in a request",
            names.len(),
            1..=MAX_FORKS,
        )?;
        if queued && names.len() > 1 {
            return Err(Error::invalid("a queued fork is requested alone"));
        }

        let record = context.store.find_forkable_checkpoint(&self.target)?;
        let manifest = record
            .manifest
            .as_ref()
            .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
        let mut template = manifest.spec.clone();
        let placed = placement.is_some();
        if let Some(rules) = placement {
            template.placement = Valid::create(rules)?.into_inner();
        }

        template.private_network = attachment(context.store, &template, network.as_deref())?;

        let mut forks = Vec::new();
        let mut replayed = Vec::new();
        for name in names {
            let mut spec = template.clone();
            let request = RequestId::derived(request_id, &format!("fork/{name}"));
            spec.name = name;
            replayed.extend(context.store.replay_fork(request, &spec)?);
            forks.push((request, spec));
        }

        // The forks of a request are stored together.
        if replayed.len() == forks.len() {
            return Ok(replayed);
        }

        if !replayed.is_empty() {
            return Err(Error::conflict(
                "fork request was already accepted with other names",
            ));
        }

        if !matches!(record.state, State::Sealing | State::Ready) {
            return Err(Error::conflict("checkpoint is not ready to fork"));
        }

        worker::validate_image(context.root, &template)?;
        let candidates = restore_candidates(context.root, context.store, &record, manifest)?;
        if candidates.is_empty() {
            return Err(Error::busy(if record.state == State::Sealing {
                "the checkpoint forks only on the worker that holds it until it is ready"
            } else {
                "no online worker can restore this checkpoint"
            }));
        }

        // Forks stay beside the checkpoint's files unless placed elsewhere.
        let holder = record.holder;
        let now = context.wall;
        Ok(context
            .store
            .create_instances(forks.into_iter().map(|(request, spec)| {
                let new = NewInstance::new(request, spec, now)
                    .fork(record.id)
                    .queued(queued);
                if placed {
                    new.scheduled(&candidates)
                } else {
                    new.targeted(holder, &candidates)
                }
            }))?)
    }
}

// What a fork keeps of its source's place on a private network: on another
// network, all of it; on the source's own, only the services it calls, since
// a copy of a database answering beside it would split its data.
fn attachment(
    store: &ControllerStore,
    template: &InstanceSpec,
    network: Option<&str>,
) -> Result<Option<Attachment>> {
    let Some(mut attachment) = template.private_network.clone() else {
        return match network {
            Some(_) => Err(Error::conflict(
                "the checkpoint's sandbox was on no private network",
            )),
            None => Ok(None),
        };
    };
    if let Some(network) = network {
        let network = store.find_private_network(network)?;
        attachment.network = network.id;
        network.validate_attachment(&attachment)?;
    } else {
        attachment.provide.clear();
        attachment.callers.clear();
        attachment.http.clear();
    }
    Ok(Some(attachment))
}

pub(crate) struct Share {
    pub target: String,

    pub request: checkpoint::ShareRequest,
}

impl Request for Share {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context
            .store
            .share_checkpoint(&self.target, self.request.shared)?)
    }
}

pub(crate) struct Export {
    pub target: String,
}

impl Request for Export {
    type Reply = Checkpoint;

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        Ok(context.store.export_checkpoint(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Checkpoint;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Checkpoint> {
        let record = context
            .store
            .checkpoint_remove_target(&self.target, self.request.request_id)?;
        // A restore or fork clones the checkpoint's files while it starts; once
        // its VMM runs from the clones, the checkpoint can go.
        if !matches!(record.state, State::Deleted) {
            for instance in context.store.list_all_instances()? {
                if record.restores.contains(&instance.attempt)
                    && matches!(instance.observed, ObservedState::Pending { .. })
                    && !context.store.restart_ready(&instance)?
                {
                    return Err(Error::conflict(
                        "a restore is still starting from this checkpoint",
                    ));
                }
            }
        }
        Ok(context
            .store
            .remove_checkpoint(&self.target, self.request.request_id, context.wall)?)
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{
        Valid,
        private_network::{NetworkSpec, ServicePort},
        time::UnixMillis,
    };
    use capsid_store::testing;

    use super::*;

    fn template(network: capsid_model::NetworkId) -> serde_json::Result<InstanceSpec> {
        serde_json::from_value(serde_json::json!({
            "name":"db","image":format!("sha256:{}", "a".repeat(64)),"argv":["app"],
            "environment":{},"resources":capsid_model::Resources::default(),
            "private_network":{
                "network":network,"provide":["db:5432"],"allow":["cache:6379"],
                "callers":["instance/web"]
            }
        }))
    }

    #[test]
    fn test_a_fork_calls_the_sources_services_unless_it_names_a_network() -> Result {
        let mut store = testing::store()?;
        let spec = |name: &str, services: &[&str]| -> Result<Valid<NetworkSpec>> {
            Ok(Valid::create(NetworkSpec {
                name: name.parse()?,
                services: services
                    .iter()
                    .map(|port| port.parse())
                    .collect::<capsid_model::Result<_>>()?,
                ordinals: Default::default(),
                holders: Default::default(),
                addresses: Default::default(),
                imports: Default::default(),
            })?)
        };
        let source = store.create_private_network(
            RequestId::new(),
            spec("app", &["db:5432", "cache:6379"])?,
            UnixMillis::now(),
        )?;
        store.create_private_network(
            RequestId::new(),
            spec("copy", &["db:5432", "cache:6379"])?,
            UnixMillis::now(),
        )?;
        store.create_private_network(
            RequestId::new(),
            spec("small", &["cache:6379"])?,
            UnixMillis::now(),
        )?;
        let template = template(source.id)?;

        let Some(caller) = attachment(&store, &template, None)? else {
            panic!("the fork lost its network");
        };
        assert_eq!(caller.network, source.id);
        assert!(caller.provide.is_empty() && caller.callers.is_empty());
        assert_eq!(caller.allow, vec!["cache:6379".parse::<ServicePort>()?]);

        let Some(moved) = attachment(&store, &template, Some("copy"))? else {
            panic!("the fork lost its network");
        };
        assert_ne!(moved.network, source.id);
        assert_eq!(moved.provide, vec!["db:5432".parse::<ServicePort>()?]);
        assert!(attachment(&store, &template, Some("small")).is_err());
        Ok(())
    }
}
