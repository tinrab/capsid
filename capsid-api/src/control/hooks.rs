use capsid_attempt::SupervisorConfig;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    HookId, RequestId,
    admission::{Admitted, Hook, HookSpec, Operation, Outcome, Target, validate_hook_name},
};
use capsid_runtime::Channel;
use capsid_store::PathHook;

use crate::GuestEndpoint;

pub(crate) struct Put {
    pub name: String,

    pub spec: HookSpec,
}

impl Request for Put {
    type Reply = Hook;

    fn run(self, context: Context<'_>) -> Result<Hook> {
        validate_hook_name(&self.name)?;
        Ok(context.store.put_hook(&self.name, self.spec)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Hook>;

    fn run(self, context: Context<'_>) -> Result<Vec<Hook>> {
        Ok(context.store.list_hooks()?)
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = Hook;

    fn run(self, context: Context<'_>) -> Result<Hook> {
        validate_hook_name(&self.name)?;
        Ok(context.store.remove_hook(&self.name)?)
    }
}

// One hook a request meets, with the script host that serves it when it is
// a script.
pub(crate) struct Planned {
    pub entry: PathHook,

    pub host: Option<GuestEndpoint>,
}

pub(crate) struct Prepared {
    // What hooks admitted under this request ID before.
    pub prior: Option<Admitted>,

    // The path of the request's project.
    pub project: String,

    pub hooks: Vec<Planned>,
}

// The hooks a request meets, in order, and what they admitted for its
// request ID if they ran before.
pub(crate) struct Prepare {
    pub operation: Operation,

    pub request_id: Option<RequestId>,
}

impl Request for Prepare {
    type Reply = Prepared;

    fn run(self, context: Context<'_>) -> Result<Prepared> {
        let prior = match self.request_id {
            Some(request) => context.store.find_admitted(request)?,
            None => None,
        };
        let entries = context.store.admission_hooks(self.operation)?;
        let mut hooks = Vec::with_capacity(entries.len());
        if !entries.is_empty() {
            let instances = context.store.all_instances()?;
            for entry in entries {
                let host = match &entry.hook.spec.target {
                    Target::Url { .. } => None,
                    // A script host of the hook's project on this host; one on
                    // another worker is not reached.
                    Target::Script { .. } => instances
                        .iter()
                        .find(|instance| {
                            instance.project == entry.hook.project
                                && instance.spec.script_host
                                && instance.worker.is_none()
                                && instance.serves_traffic()
                        })
                        .map(|instance| -> Result<GuestEndpoint> {
                            let config: SupervisorConfig = capsid_host::read_json(
                                &context.root.attempt(instance.attempt).supervisor(),
                            )?;
                            Ok(GuestEndpoint {
                                channel: Channel::of(context.root, &config.launch()),
                                attempt: instance.attempt,
                            })
                        })
                        .transpose()?,
                };
                hooks.push(Planned { entry, host });
            }
        }

        Ok(Prepared {
            prior,
            project: context.store.project_path()?,
            hooks,
        })
    }
}

pub(crate) struct Record {
    pub request_id: RequestId,

    pub name: Option<String>,

    pub admitted: Option<Admitted>,

    pub outcomes: Vec<(HookId, Outcome)>,
}

impl Request for Record {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        if self.outcomes.is_empty() {
            return Err(Error::internal("an admission records at least one hook"));
        }

        Ok(context.store.record_admission(
            self.request_id,
            self.name,
            self.admitted.as_ref(),
            &self.outcomes,
            context.wall,
        )?)
    }
}
