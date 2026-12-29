// Rejections of promises that nothing handles. V8 reports one as it happens,
// also when a handler follows in the same turn, so they are logged only at the
// end of the turn.

use crate::executor::{modules, ops};

// `callback_scope!` expands to unsafe blocks in the v8 crate, where this
// crate's lint may not reach them, so an expectation could go unfulfilled.
#[allow(
    unsafe_code,
    reason = "a promise rejection callback opens its scope with callback_scope!"
)]
pub(crate) extern "C" fn track(message: v8::PromiseRejectMessage) {
    // SAFETY: V8 calls this only while the isolate runs, on its thread with a
    // context entered, which is what a callback scope needs.
    v8::callback_scope!(unsafe scope, &message);
    let promise = v8::Global::new(scope, message.get_promise());
    match message.get_event() {
        v8::PromiseRejectEvent::PromiseRejectWithNoHandler => {
            let reason = message
                .get_value()
                .unwrap_or_else(|| v8::undefined(scope).into());
            let reason = v8::Global::new(scope, reason);
            let invocation = ops::current(scope);
            if let Some(state) = ops::state(scope) {
                state.rejected(promise, reason, invocation);
            }
        }
        v8::PromiseRejectEvent::PromiseHandlerAddedAfterReject => {
            if let Some(state) = ops::state(scope) {
                state.handled(&promise);
            }
        }
        v8::PromiseRejectEvent::PromiseRejectAfterResolved
        | v8::PromiseRejectEvent::PromiseResolveAfterResolved => {}
    }
}

// Logs the rejections that nothing handled in the turn that ends.
pub(crate) fn log(scope: &mut v8::PinScope<'_, '_>) {
    let unhandled = ops::state(scope)
        .map(|state| state.unhandled())
        .unwrap_or_default();
    for (reason, invocation) in unhandled {
        let reason = v8::Local::new(scope, &reason);
        let message = format!("unhandled rejection: {}", modules::describe(scope, reason));
        if let Some(state) = ops::state(scope) {
            state.log(invocation, "error".to_owned(), message);
        }
    }
}
