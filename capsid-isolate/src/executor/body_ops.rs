// The ops on bodies. The runtime layer knows a request it makes, and any body
// the host holds for it, by a number: a source is what the host reads for the
// script, an outlet what the script writes. Both belong to the invocation that
// made them and go when it ends.

use std::sync::Arc;

use http_body_util::BodyExt as _;
use hyper::body::Bytes;
use tokio::{sync::Mutex, task};
use tokio_util::sync::CancellationToken;

use crate::{
    body::{self, Body, Reader, Stream, Writer},
    executor::{
        durable_ops,
        failure::{FetchError, NotBytes},
        ops::{bytes, current, pending, set, state, throw},
        state::{Settled, State},
    },
    invocation::Outcome,
};

// A request a script made, or the body of one, which dropping it cancels.
pub(crate) struct Source {
    owner: u32,

    cancelled: CancellationToken,

    // The body, once the head arrived.
    stream: Option<Arc<Mutex<Stream>>>,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.cancelled.cancel();
    }
}

// A body a script writes.
pub(crate) struct Outlet {
    owner: u32,

    writer: Writer,

    // What reads it, until a request or a response takes it along.
    reader: Option<Reader>,

    // Set once the script ended the body, when its reader may go.
    ending: bool,

    // Cancelled with the outlet, which frees a write that waits for a slow
    // reader.
    dropped: CancellationToken,
}

impl Drop for Outlet {
    fn drop(&mut self) {
        self.dropped.cancel();
    }
}

impl Outlet {
    pub(crate) fn left(&self) -> bool {
        !self.ending && self.writer.left()
    }
}

impl State {
    pub(crate) fn add_source(&mut self, owner: u32, stream: Option<Stream>) -> u32 {
        let number = self.issue_id();
        self.sources.insert(
            number,
            Source {
                owner,
                cancelled: CancellationToken::new(),
                stream: stream.map(|stream| Arc::new(Mutex::new(stream))),
            },
        );
        number
    }

    // Gives request `number` the body that came with its head; false when it
    // was cancelled meanwhile.
    pub(crate) fn opened_source(&mut self, number: u32, stream: Option<Stream>) -> bool {
        let Some(stream) = stream else {
            return self.sources.remove(&number).is_some();
        };
        match self.sources.get_mut(&number) {
            Some(source) => {
                source.stream = Some(Arc::new(Mutex::new(stream)));
                true
            }
            None => false,
        }
    }

    // What tells when request `number` is cancelled.
    pub(crate) fn cancelled(&self, number: u32) -> Option<CancellationToken> {
        Some(self.sources.get(&number)?.cancelled.clone())
    }

    // Forgets outlet `number`, whose body ended; what is left of its
    // invocation is its `waitUntil` work.
    pub(crate) fn closed_outlet(&mut self, number: u32) {
        if let Some(outlet) = self.outlets.remove(&number)
            && let Some(invocation) = self.invocations.get_mut(&outlet.owner)
            && invocation.answer == Some(number)
        {
            invocation.answered();
        }
    }

    // Drops what invocation `id` still reads and writes.
    pub(crate) fn release_bodies(&mut self, id: u32) {
        self.sources.retain(|_, source| source.owner != id);
        self.outlets.retain(|_, outlet| outlet.owner != id);
    }
}

pub(crate) fn install(
    scope: &mut v8::PinScope<'_, '_>,
    ops: v8::Local<'_, v8::Object>,
) -> Option<()> {
    set(scope, ops, "task", task)?;
    set(scope, ops, "read", read)?;
    set(scope, ops, "cancel", cancel)?;
    set(scope, ops, "open", open)?;
    set(scope, ops, "write", write)?;
    set(scope, ops, "close", close)?;
    set(scope, ops, "abandon", abandon)
}

// The body argument of an op: bytes, the number of an outlet, or null.
pub(crate) fn body_argument(
    scope: &mut v8::PinScope<'_, '_>,
    value: v8::Local<v8::Value>,
) -> Result<Option<Argument>, NotBytes> {
    if !value.is_uint32() {
        return Ok(bytes(value)?.map(|bytes| Argument::Bytes(Bytes::from(bytes))));
    }

    let number = value.uint32_value(scope).unwrap_or_default();
    let outlet = state(scope).and_then(|state| state.outlets.get_mut(&number));
    let reader = outlet.and_then(|outlet| outlet.reader.take());
    reader
        .map(|reader| Some(Argument::Outlet { number, reader }))
        .ok_or(NotBytes)
}

pub(crate) enum Argument {
    Bytes(Bytes),

    Outlet { number: u32, reader: Reader },
}

impl Argument {
    // As the body of a message with `headers`.
    pub(crate) fn body(self, headers: &[(String, String)]) -> Body {
        match self {
            Self::Bytes(bytes) => Body::Whole(bytes),
            Self::Outlet { reader, .. } => Body::Stream(Box::pin(reader.with_length(headers))),
        }
    }
}

// The running invocation, unless it ended: its code may go on, but has
// nothing that would end what it opens.
fn owner(scope: &mut v8::PinScope<'_, '_>) -> Option<u32> {
    let owner = current(scope)
        .filter(|id| state(scope).is_some_and(|state| state.invocations.contains_key(id)));
    if owner.is_none() {
        throw(
            scope,
            "a request or a body belongs to a running invocation; keep one alive with waitUntil",
        );
    }
    owner
}

fn number(scope: &v8::PinScope<'_, '_>, args: &v8::FunctionCallbackArguments) -> u32 {
    args.get(0).uint32_value(scope).unwrap_or_default()
}

fn returns(scope: &v8::PinScope<'_, '_>, rv: &mut v8::ReturnValue, number: u32) {
    rv.set(v8::Integer::new_from_unsigned(scope, number).into());
}

// `task()` gives the number of a request to make.
fn task(scope: &mut v8::PinScope, _: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let Some(owner) = owner(scope) else {
        return;
    };
    if let Some(number) = state(scope).map(|state| state.add_source(owner, None)) {
        returns(scope, &mut rv, number);
    }
}

// `read(number)` settles with the next piece of a source, or null at its
// end.
fn read(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let number = number(scope, &args);
    let source = state(scope).and_then(|state| state.sources.get(&number));
    let cancelled = source.map(|source| source.cancelled.clone());
    let stream = source.and_then(|source| source.stream.clone());
    let Some((promise, reporter)) = pending(scope) else {
        return;
    };
    task::spawn_local(async move {
        let read = async {
            let stream = stream.ok_or(FetchError::Cancelled)?;
            let data = piece(&mut *stream.lock().await).await?;
            Ok(Settled::Read { number, data })
        };
        reporter.complete(until(cancelled, read).await);
    });
    rv.set(promise.into());
}

// Runs `work` until it ends or its request is cancelled.
pub(crate) async fn until(
    cancelled: Option<CancellationToken>,
    work: impl Future<Output = Result<Settled, FetchError>>,
) -> Result<Settled, FetchError> {
    let cancelled = cancelled.ok_or(FetchError::Cancelled)?;
    tokio::select! {
        biased;
        () = cancelled.cancelled() => Err(FetchError::Cancelled),
        result = work => result,
    }
}

// The next bytes of a body, past what has none, such as trailers.
async fn piece(stream: &mut Stream) -> Result<Option<Bytes>, FetchError> {
    while let Some(frame) = stream.frame().await {
        if let Ok(data) = frame.map_err(FetchError::Body)?.into_data()
            && !data.is_empty()
        {
            return Ok(Some(data));
        }
    }
    Ok(None)
}

// `cancel(number)` ends a request, or stops reading its body.
fn cancel(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let number = number(scope, &args);
    if let Some(state) = state(scope) {
        state.sources.remove(&number);
    }
}

// `open()` gives the number of a new outlet.
fn open(scope: &mut v8::PinScope, _: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let Some(owner) = owner(scope) else {
        return;
    };
    let Some(state) = state(scope) else {
        return;
    };
    let number = state.issue_id();
    let (writer, reader) = body::channel();
    state.outlets.insert(
        number,
        Outlet {
            owner,
            writer,
            reader: Some(reader),
            ending: false,
            dropped: CancellationToken::new(),
        },
    );
    returns(scope, &mut rv, number);
}

// `write(number, bytes)` settles once an outlet took the piece, which waits
// for the one before it and, in an object, for the commits made so far.
fn write(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let number = number(scope, &args);
    let data = match bytes(args.get(1)) {
        Ok(data) => Bytes::from(data.unwrap_or_default()),
        Err(error) => return throw(scope, &error.to_string()),
    };
    let outlet = state(scope)
        .and_then(|state| state.outlets.get(&number))
        .map(|outlet| (outlet.writer.clone(), outlet.dropped.clone()));
    let gate = durable_ops::gate(scope);
    let Some((promise, reporter)) = pending(scope) else {
        return;
    };
    task::spawn_local(async move {
        let Some((writer, dropped)) = outlet else {
            return reporter.complete(Err(body::Left.into()));
        };
        let written = async {
            durable_ops::opened(gate).await?;
            writer.write(data).await?;
            Ok(Settled::Written)
        };
        reporter.complete(until(Some(dropped), written).await);
    });
    rv.set(promise.into());
}

// `close(number)` ends an outlet's body, after the pieces and the commits
// before it.
fn close(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let number = number(scope, &args);
    let outlet = state(scope)
        .and_then(|state| state.outlets.get_mut(&number))
        .map(|outlet| {
            outlet.ending = true;
            (outlet.writer.clone(), outlet.dropped.clone())
        });
    let gate = durable_ops::gate(scope);
    let Some((promise, reporter)) = pending(scope) else {
        return;
    };
    task::spawn_local(async move {
        let Some((writer, dropped)) = outlet else {
            return reporter.complete(Err(body::Left.into()));
        };
        let ended = async {
            durable_ops::opened(gate).await?;
            writer.end().await?;
            Ok(Settled::Closed { number })
        };
        reporter.complete(until(Some(dropped), ended).await);
    });
    rv.set(promise.into());
}

// `abandon(number)` breaks an outlet's body off. Returns whether nobody read
// it any more, which is then why it wasn't written to its end.
fn abandon(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let number = number(scope, &args);
    let Some(state) = state(scope) else {
        return;
    };
    let left = match state.outlets.remove(&number) {
        Some(outlet) => {
            let left = outlet.writer.left();
            if left
                && let Some(invocation) = state.invocations.get_mut(&outlet.owner)
                && invocation.answer == Some(number)
            {
                invocation.leave(Outcome::Cancelled);
            }
            left
        }
        None => true,
    };
    rv.set_bool(left);
}
