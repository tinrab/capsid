use std::{collections::BTreeMap, env, ptr, time::Instant};

use capsid_core::{ErrorReport, units::mib};
use capsid_model::{
    bucket::METADATA_HEADER_PREFIX,
    durable::METHOD_HEADER,
    kind::OWNER_HEADER,
    ledger::SNAPSHOT_OBJECTS_TYPE,
    script::{API_BINDING, LoadedVersion, SANDBOXES_BINDING},
};
use capsid_protocol::{
    entries,
    guest::{REQUEST_HEADER, SNAPSHOT_DIGEST_HEADER, SNAPSHOT_INDEX_HEADER},
    network::BROKER_URL,
};
use hyper::body::Bytes;
use serde::Serialize;
use v8::json;

use crate::{
    body::Body,
    conversion::to_usize,
    executor::{
        failure::{FetchError, LoadError},
        limits, modules, ops, rejections,
        state::{Settled, State},
    },
    sockets::SOCKET_HEADER,
};

const RUNTIME: &str = include_str!("../../js/runtime.js");

// The factories that `runtime.js` puts together, in the order it takes them.
const FACTORIES: [&str; 4] = [
    include_str!("../../js/streams.js"),
    include_str!("../../js/web.js"),
    include_str!("../../js/bindings.js"),
    include_str!("../../js/durables.js"),
];

// What the version binds in `env`, as `runtime.js` takes it.
#[derive(Serialize)]
struct Config<'a> {
    values: &'a BTreeMap<String, String>,

    durables: DurableBindings<'a>,

    guest: GuestBindings<'a>,
}

// The version's durable bindings, by name in `env`, as the runtime layer
// takes them.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DurableBindings<'a> {
    bindings: BTreeMap<&'a str, &'a str>,

    method_header: &'a str,

    socket_header: &'a str,
}

impl<'a> DurableBindings<'a> {
    fn of(version: &'a LoadedVersion) -> Self {
        Self {
            bindings: version
                .durables
                .iter()
                .map(|(name, binding)| (name.as_str(), binding.class.as_str()))
                .collect(),
            method_header: METHOD_HEADER,
            socket_header: SOCKET_HEADER,
        }
    }
}

// The version's bindings in `env` that go through the guest API, with the
// headers it reads.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GuestBindings<'a> {
    buckets: Vec<&'a str>,

    ledgers: Vec<&'a str>,

    entries_type: &'a str,

    snapshot_objects_type: &'a str,

    snapshot_index_header: &'a str,

    snapshot_digest_header: &'a str,

    functions: BTreeMap<&'a str, &'a str>,

    kms: BTreeMap<&'a str, &'a str>,

    ca: BTreeMap<&'a str, &'a str>,

    sandboxes: Option<&'a str>,

    api: &'a str,

    metadata_prefix: &'a str,

    request_header: &'a str,

    owner_header: &'a str,
}

impl<'a> GuestBindings<'a> {
    fn of(version: &'a LoadedVersion) -> Self {
        Self {
            buckets: version.buckets.keys().map(String::as_str).collect(),
            ledgers: version.ledgers.keys().map(String::as_str).collect(),
            entries_type: entries::CONTENT_TYPE,
            snapshot_objects_type: SNAPSHOT_OBJECTS_TYPE,
            snapshot_index_header: SNAPSHOT_INDEX_HEADER,
            snapshot_digest_header: SNAPSHOT_DIGEST_HEADER,
            functions: version
                .functions
                .iter()
                .map(|(binding, function)| (binding.as_str(), function.as_str()))
                .collect(),
            kms: version
                .kms
                .iter()
                .map(|(binding, key)| (binding.as_str(), key.as_str()))
                .collect(),
            ca: version
                .ca
                .iter()
                .map(|(binding, authority)| (binding.as_str(), authority.as_str()))
                .collect(),
            sandboxes: version.sandboxes.then_some(SANDBOXES_BINDING),
            api: API_BINDING,
            metadata_prefix: METADATA_HEADER_PREFIX,
            request_header: REQUEST_HEADER,
            owner_header: OWNER_HEADER,
        }
    }
}

// What an event brings besides its fields: nothing, bytes, or a body to read
// by its number.
pub(crate) enum Input {
    None,

    Bytes(Bytes),

    Source(u32),
}

// What an op gives the script once it finished.
enum Value {
    Nothing,

    End,

    Piece(Bytes),

    // The head of a response, with its body unless the script reads it by
    // the request's number.
    Head { meta: String, whole: Option<Bytes> },
}

impl State {
    // Updates the timers and bodies for what finished, and returns what the
    // script gets of it.
    fn settled(&mut self, settled: Settled) -> Result<Value, FetchError> {
        Ok(match settled {
            Settled::Slept { timer } => {
                self.timers.remove(&timer);
                Value::Nothing
            }
            Settled::Written => Value::Nothing,
            Settled::Closed { number } => {
                self.closed_outlet(number);
                Value::Nothing
            }
            Settled::Read {
                data: Some(data), ..
            } => Value::Piece(data),
            Settled::Read { number, data: None } => {
                self.sources.remove(&number);
                Value::End
            }
            Settled::Fetched { number, meta, body } => {
                let (whole, stream) = match body {
                    Body::Whole(bytes) => (Some(bytes), None),
                    Body::Stream(stream) => (None, Some(stream)),
                };
                if !self.opened_source(number, stream) {
                    return Err(FetchError::Cancelled);
                }
                Value::Head { meta, whole }
            }
        })
    }
}

// One version of a script in its own isolate, with the runtime layer and the
// script's modules evaluated.
//
// An executor thread holds many isolates. An owned isolate stays entered from
// its creation until it is dropped, and V8 requires those drops in reverse
// order, so each isolate is shared instead: it is entered only while its
// lock is held for a turn, and can be dropped in any order.
pub(crate) struct ScriptIsolate {
    // The context and functions are dropped before the isolate they live in.
    context: v8::Global<v8::Context>,

    dispatch: v8::Global<v8::Function>,

    // The main module's namespace: the default export's handlers and the
    // classes that durables run.
    namespace: v8::Global<v8::Object>,

    isolate: v8::SharedIsolate,

    pub(crate) last_used: Instant,
}

// A new isolate with its limits and its state, before any code runs in it.
#[expect(
    unsafe_code,
    reason = "an executor thread holds many isolates, which only a shared isolate allows"
)]
pub(crate) fn create(
    version: &LoadedVersion,
    state: State,
) -> Result<v8::SharedIsolate, LoadError> {
    let memory = to_usize(
        mib(u64::from(version.limits.memory_mib)),
        "isolate memory limit",
    )
    .map_err(|error| LoadError::Runtime(error.report().to_string()))?;
    let mut isolate = v8::Isolate::new(v8::CreateParams::default().heap_limits(0, memory));
    isolate.set_microtasks_policy(v8::MicrotasksPolicy::Explicit);
    isolate.add_near_heap_limit_callback(limits::near_heap_limit, ptr::null_mut());
    isolate.set_allow_wasm_code_generation_callback(limits::deny_wasm);
    isolate.set_promise_reject_callback(rejections::track);
    isolate.set_slot(state);
    // SAFETY: the isolate was created on this thread and no other isolate is
    // entered on it, as every other one is shared and unlocked between turns.
    // Its slot holds only `State`, which is `Send`, its callbacks are plain
    // functions with no data, and no `Global` of it has been opened.
    unsafe { isolate.try_into_shared() }.map_err(|error| LoadError::Shared(error.kind()))
}

impl ScriptIsolate {
    // Evaluates the runtime layer and the version's modules in `isolate`.
    pub(crate) fn load(
        isolate: v8::SharedIsolate,
        version: &LoadedVersion,
    ) -> Result<Self, LoadError> {
        let evaluated = {
            let mut locker = isolate.lock();
            let evaluated = evaluate_version(&mut locker, version);
            // What a version logged before it failed says why it did.
            if let Some(state) = locker.get_slot_mut::<State>() {
                state.print_outside();
            }
            evaluated
        };
        let Evaluated {
            context,
            dispatch,
            namespace,
        } = evaluated?;
        Ok(Self {
            context,
            dispatch,
            namespace,
            isolate,
            last_used: Instant::now(),
        })
    }

    pub(crate) fn handle(&self) -> v8::IsolateHandle {
        self.isolate.thread_safe_handle()
    }

    // Runs `f` on the isolate's state, under its lock.
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut State) -> R) -> Option<R> {
        let mut locker = self.isolate.lock();
        locker.get_slot_mut::<State>().map(f)
    }

    // Whether the script's buffers hold more than its memory limit, garbage
    // aside. They live outside V8's heap, whose own limit doesn't count them.
    pub(crate) fn outgrown(&self) -> bool {
        let mut locker = self.isolate.lock();
        let Some(limit) = locker
            .get_slot::<State>()
            .and_then(|state| to_usize(mib(u64::from(state.limits.memory_mib)), "limit").ok())
        else {
            return false;
        };
        if locker.get_heap_statistics().external_memory() <= limit {
            return false;
        }

        locker.low_memory_notification();
        locker.get_heap_statistics().external_memory() > limit
    }

    // Runs one event of invocation `id`, or one that belongs to no
    // invocation.
    pub(crate) fn dispatch(&self, id: Option<u32>, kind: &str, meta: &str, body: Input) {
        let mut locker = self.isolate.lock();
        v8::scope!(let scope, &mut *locker);
        let context = v8::Local::new(scope, &self.context);
        let scope = &mut v8::ContextScope::new(scope, context);
        v8::tc_scope!(let tc, scope);
        let marker: v8::Local<v8::Value> = match id {
            Some(id) => v8::Integer::new_from_unsigned(tc, id).into(),
            None => v8::undefined(tc).into(),
        };
        let (Some(kind), Some(meta)) = (v8::String::new(tc, kind), v8::String::new(tc, meta))
        else {
            return;
        };
        let body: v8::Local<v8::Value> = match body {
            Input::None => v8::null(tc).into(),
            Input::Bytes(bytes) => match ops::uint8_array(tc, bytes.into()) {
                Some(array) => array.into(),
                None => v8::null(tc).into(),
            },
            Input::Source(number) => v8::Integer::new_from_unsigned(tc, number).into(),
        };
        let namespace = v8::Local::new(tc, &self.namespace);
        let dispatch = v8::Local::new(tc, &self.dispatch);
        tc.set_continuation_preserved_embedder_data(marker);
        let receiver = v8::undefined(tc).into();
        dispatch.call(
            tc,
            receiver,
            &[marker, kind.into(), meta.into(), body, namespace.into()],
        );
        let cleared = v8::undefined(tc).into();
        tc.set_continuation_preserved_embedder_data(cleared);
        tc.perform_microtask_checkpoint();
        rejections::log(tc);
    }

    // Settles the promise of an async op.
    pub(crate) fn settle(&self, promise: u32, result: Result<Settled, FetchError>) {
        let mut locker = self.isolate.lock();
        let Some(state) = locker.get_slot_mut::<State>() else {
            return;
        };
        let Some(resolver) = state.promises.remove(&promise) else {
            return;
        };
        let result = result.and_then(|settled| state.settled(settled));

        v8::scope!(let scope, &mut *locker);
        let context = v8::Local::new(scope, &self.context);
        let scope = &mut v8::ContextScope::new(scope, context);
        v8::tc_scope!(let tc, scope);
        let resolver = v8::Local::new(tc, &resolver);
        match result {
            Ok(Value::Nothing) => {
                let value = v8::undefined(tc).into();
                resolver.resolve(tc, value);
            }
            Ok(Value::End) => {
                let value = v8::null(tc).into();
                resolver.resolve(tc, value);
            }
            Ok(Value::Piece(data)) => {
                if let Some(array) = ops::uint8_array(tc, data.into()) {
                    resolver.resolve(tc, array.into());
                }
            }
            Ok(Value::Head { meta, whole }) => {
                let body: Option<v8::Local<v8::Value>> = match whole {
                    Some(bytes) => ops::uint8_array(tc, bytes.into()).map(Into::into),
                    None => Some(v8::Boolean::new(tc, true).into()),
                };
                if let (Some(meta), Some(body)) = (v8::String::new(tc, &meta), body) {
                    let pair = v8::Array::new_with_elements(tc, &[meta.into(), body]);
                    resolver.resolve(tc, pair.into());
                }
            }
            Err(error) => {
                if let Some(message) = v8::String::new(tc, &error.report().to_string()) {
                    let error = if error.is_type_error() {
                        v8::Exception::type_error(tc, message)
                    } else {
                        v8::Exception::error(tc, message)
                    };
                    resolver.reject(tc, error);
                }
            }
        }

        tc.perform_microtask_checkpoint();
        rejections::log(tc);
    }
}

// What an isolate keeps of its evaluated version.
struct Evaluated {
    context: v8::Global<v8::Context>,

    dispatch: v8::Global<v8::Function>,

    namespace: v8::Global<v8::Object>,
}

fn evaluate_version(
    isolate: &mut v8::Isolate,
    version: &LoadedVersion,
) -> Result<Evaluated, LoadError> {
    v8::scope!(let scope, isolate);
    let context = v8::Context::new(scope, Default::default());
    let scope = &mut v8::ContextScope::new(scope, context);
    let (dispatch, context) = runtime(scope, context, version)?;
    context.set_allow_generation_from_strings(false);
    let namespace = modules::evaluate(scope, &version.modules, &version.main)?;
    rejections::log(scope);
    Ok(Evaluated {
        context: v8::Global::new(scope, context),
        dispatch,
        namespace,
    })
}

// The value of a script in `js/`.
fn evaluate<'s>(scope: &v8::PinScope<'s, '_>, source: &str) -> Option<v8::Local<'s, v8::Value>> {
    let source = v8::String::new(scope, source)?;
    v8::Script::compile(scope, source, None)?.run(scope)
}

// Evaluates the files of the runtime layer, and calls `runtime.js` with the
// ops, `config`, and the other files' factories for the function that runs one
// event. Without one, the scope has the exception.
fn compose<'s>(scope: &mut v8::PinScope<'s, '_>, config: &str) -> Option<v8::Local<'s, v8::Value>> {
    let ops = ops::install(scope)?;
    let config = v8::String::new(scope, config)?;
    let config = json::parse(scope, config)?;
    let mut arguments = vec![ops.into(), config];
    for factory in FACTORIES {
        arguments.push(evaluate(scope, factory)?);
    }

    let runtime = v8::Local::<v8::Function>::try_from(evaluate(scope, RUNTIME)?).ok()?;
    let receiver = v8::undefined(scope).into();
    runtime.call(scope, receiver, &arguments)
}

// Evaluates the runtime layer, which defines the Web APIs and returns the
// function that runs one invocation.
fn runtime<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    context: v8::Local<'s, v8::Context>,
    version: &LoadedVersion,
) -> Result<(v8::Global<v8::Function>, v8::Local<'s, v8::Context>), LoadError> {
    // A host under brokered egress names its broker in its environment, which
    // scripts reach only through `env`.
    let mut env = version.env.clone();
    if let Ok(url) = env::var(BROKER_URL) {
        env.insert(BROKER_URL.to_owned(), url);
    }

    let config = serde_json::to_string(&Config {
        values: &env,
        durables: DurableBindings::of(version),
        guest: GuestBindings::of(version),
    })?;
    v8::tc_scope!(let tc, scope);
    let Some(dispatch) = compose(tc, &config) else {
        return Err(LoadError::Runtime(match tc.exception() {
            Some(exception) => modules::describe(tc, exception),
            None => "V8 ran out of memory".to_owned(),
        }));
    };
    let Ok(dispatch) = v8::Local::<v8::Function>::try_from(dispatch) else {
        return Err(LoadError::Runtime(
            "it did not return its dispatch function".to_owned(),
        ));
    };
    Ok((v8::Global::new(tc, dispatch), context))
}
