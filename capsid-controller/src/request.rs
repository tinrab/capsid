use capsid_error::{Error, Result};
use capsid_host::diagnostic;
use capsid_model::{ProjectId, RequestId, access::Principal};
use capsid_protocol::ErrorReport;
use capsid_store::PoolAccess;
use tokio::sync::oneshot;

use crate::Context;

pub type Reply<T> = oneshot::Sender<Result<T>>;

pub type Job = Box<dyn for<'a> FnOnce(Result<Context<'a>>) + Send>;

// The instance a request reaches: lifecycle access mutates it, a lease only uses it.
pub enum InstanceUse<'a> {
    Lifecycle(&'a str),

    Lease(&'a str),
}

pub trait Request: Send + Sized + 'static {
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
        let context = context.and_then(|mut context| {
            context.store.set_scope(scope);
            context.store.set_actor(actor);
            admit(&request, &mut context).map(|()| context)
        });
        let context = match context {
            Ok(context) => context,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        request.respond(context, reply);
    })
}

#[cfg(any(test, feature = "testing"))]
pub fn execute<R: Request>(request: R, mut context: Context<'_>) -> Result<R::Reply> {
    admit(&request, &mut context)?;
    request.run(context)
}

// Requests carrying an automatic restart's ID would replay or forge that operation.
pub fn reject_internal(request: RequestId) -> Result<()> {
    if request.is_internal() {
        return Err(Error::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }
    Ok(())
}

fn admit<R: Request>(request: &R, context: &mut Context<'_>) -> Result<()> {
    context
        .worker
        .reserve_acquisitions(context.pulls.reservations());
    if let Some(id) = request.request_id() {
        reject_internal(id)?;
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
