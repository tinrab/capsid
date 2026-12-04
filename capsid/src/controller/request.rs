use capsid_host::diagnostic;
use capsid_model::{ProjectId, RequestId, access::Principal};
use capsid_protocol::ErrorReport;
use capsid_store::PoolAccess;
use tokio::sync::oneshot;

use super::Context;
use capsid_error::{Error, Result};

pub(crate) type Reply<T> = oneshot::Sender<Result<T>>;

pub(crate) type Job = Box<dyn for<'a> FnOnce(Result<Context<'a>>) + Send>;

// The instance a request reaches: lifecycle access mutates it, a lease only uses it.
pub(crate) enum InstanceUse<'a> {
    Lifecycle(&'a str),

    Lease(&'a str),
}

pub(crate) trait Request: Send + Sized + 'static {
    type Reply: Send + 'static;

    const ADMITS_RESOURCES: bool = false;

    fn run(self, context: Context<'_>) -> Result<Self::Reply>;

    fn request_id(&self) -> Option<RequestId> {
        None
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        None
    }

    fn respond(self, context: Context<'_>, reply: Reply<Self::Reply>) {
        let _ = reply.send(self.run(context));
    }
}

// The actor clears the scope after every job, so the controller's own loops see
// every project.
pub(crate) fn job<R: Request>(
    scope: Option<ProjectId>,
    actor: Option<Principal>,
    request: R,
    reply: Reply<R::Reply>,
) -> Job {
    Box::new(move |context: Result<Context<'_>>| {
        match context.and_then(|mut context| {
            context.store.set_scope(scope);
            context.store.set_actor(actor);
            admit(&request, &mut context).map(|()| context)
        }) {
            Ok(context) => request.respond(context, reply),
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    })
}

#[cfg(test)]
pub(crate) fn execute<R: Request>(request: R, mut context: Context<'_>) -> Result<R::Reply> {
    admit(&request, &mut context)?;
    request.run(context)
}

fn admit<R: Request>(request: &R, context: &mut Context<'_>) -> Result<()> {
    context.worker.admission_mut().acquisitions = context.pulls.reservations();
    if request.request_id().is_some_and(RequestId::is_internal) {
        return Err(Error::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }

    if let Some(instance) = request.instance() {
        check_instance_access(context, instance)?;
    }

    if R::ADMITS_RESOURCES
        && let Err(error) = context.refresh_admission()
    {
        // Existing receipts remain replayable. New admission fails closed
        // through the unavailable worker budget, while stop remains usable.
        diagnostic::error!("shared resource reservations: {}", error.report());
    }
    Ok(())
}

fn check_instance_access(context: &mut Context<'_>, target: InstanceUse<'_>) -> Result<()> {
    let store = &mut *context.store;
    let (target, access) = match target {
        InstanceUse::Lifecycle(target) => (target, PoolAccess::Lifecycle),
        InstanceUse::Lease(target) => (target, PoolAccess::Lease(&context.boot)),
    };
    let instance = store.find_instance(target)?;
    store.pool_access(instance.id, access)?;
    if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
        return Err(Error::conflict(
            "instance is owned by an active checkpoint or template capture",
        ));
    }
    Ok(())
}
