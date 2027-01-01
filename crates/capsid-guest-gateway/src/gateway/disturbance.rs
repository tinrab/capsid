use std::sync::Arc;

use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse as _, Response},
};
use capsid_error::Error;
use capsid_model::fault::Party;
use tokio::time;

use crate::{gateway::Context, ledgers::Unwritten};

// A call that a partition keeps from its answer, in the extensions of the
// response that stands for it. Whatever it had begun may have been done.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("a fault cut the call")]
pub(crate) struct Cut;

// Lets the faults between the sandbox and the guest API take effect.
pub(crate) async fn disturb(
    State(context): State<Arc<Context>>,
    request: Request,
    next: Next,
) -> Response {
    let faults = &context.gateway.faults;
    let caller = Party::Instance(context.attempt.instance.id);
    let called = async {
        let hold = faults.hold(caller, Party::Api);
        if !hold.is_zero() {
            time::sleep(hold).await;
        }

        let writes = !request.method().is_safe();
        let response = next.run(request).await;
        if writes && response.status().is_success() && faults.loses_answer(caller, Party::Api) {
            let lost = Error::timed_out("a fault lost the answer, so the write may have been done");
            return Unwritten::from(lost).into_response();
        }
        response
    };
    tokio::select! {
        biased;
        () = faults.cut(caller, Party::Api) => {
            let mut response = Response::default();
            response.extensions_mut().insert(Cut);
            response
        }
        response = called => response,
    }
}
