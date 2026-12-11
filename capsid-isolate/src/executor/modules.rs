use std::{cell::RefCell, collections::HashMap, num::NonZeroI32};

use capsid_model::script::{Module, ModuleKind};
use v8::script_compiler;

use crate::executor::failure::LoadError;

// The modules of the version being loaded on this thread, which the resolve
// callback reads: V8 gives it no state of its own.
#[derive(Default)]
struct Registry {
    modules: HashMap<String, v8::Global<v8::Module>>,

    names: HashMap<NonZeroI32, String>,
}

thread_local! {
    static REGISTRY: RefCell<Registry> = RefCell::new(Registry::default());
}

// The ES module text of a module: text and JSON modules export their content
// as the default export.
fn source(module: &Module) -> String {
    match module.kind {
        ModuleKind::Esm => module.source.clone(),
        ModuleKind::Text => format!(
            "export default {};",
            serde_json::Value::String(module.source.clone())
        ),
        ModuleKind::Json => format!("export default {};", module.source),
    }
}

// The module `specifier` names from the module `referrer`: a path relative to
// the referrer's directory, or one from the version's root.
fn resolve_name(referrer: &str, specifier: &str) -> Option<String> {
    if let Some(absolute) = specifier.strip_prefix('/') {
        return resolve_name("", &format!("./{absolute}"));
    }

    if !specifier.starts_with("./") && !specifier.starts_with("../") {
        return None;
    }

    let mut segments: Vec<&str> = referrer
        .rsplit_once('/')
        .map_or_else(Vec::new, |(directory, _)| directory.split('/').collect());
    for segment in specifier.split('/') {
        match segment {
            "." | "" => {}
            ".." => {
                segments.pop()?;
            }
            segment => segments.push(segment),
        }
    }
    Some(segments.join("/"))
}

// Compiles every module of a version, links them, evaluates the main module,
// and returns its namespace.
pub(crate) fn evaluate(
    scope: &mut v8::PinScope<'_, '_>,
    modules: &[Module],
    main: &str,
) -> Result<v8::Global<v8::Object>, LoadError> {
    let result = load(scope, modules, main);
    REGISTRY.set(Registry::default());
    result
}

macro_rules! failure {
    ($scope:expr, $context:expr) => {{
        if $scope.has_terminated() {
            return Err(LoadError::Terminated($context.to_owned()));
        }
        let message = match $scope.exception() {
            Some(exception) => describe($scope, exception),
            None => "unknown error".to_owned(),
        };
        return Err(LoadError::Script {
            module: $context.to_owned(),
            message,
        });
    }};
}

fn load(
    scope: &mut v8::PinScope<'_, '_>,
    modules: &[Module],
    main: &str,
) -> Result<v8::Global<v8::Object>, LoadError> {
    v8::tc_scope!(let tc, scope);
    for module in modules {
        let Some(text) = v8::String::new(tc, &source(module)) else {
            return Err(LoadError::Allocation(module.name.clone()));
        };
        let Some(name) = v8::String::new(tc, &module.name) else {
            return Err(LoadError::Allocation(module.name.clone()));
        };
        let origin = v8::ScriptOrigin::new(
            tc,
            name.into(),
            0,
            0,
            false,
            0,
            None,
            false,
            false,
            true,
            None,
        );
        let mut compiled = script_compiler::Source::new(text, Some(&origin));
        let Some(compiled) = script_compiler::compile_module(tc, &mut compiled) else {
            failure!(tc, module.name);
        };
        let global = v8::Global::new(tc, compiled);
        REGISTRY.with_borrow_mut(|registry| {
            registry
                .names
                .insert(compiled.get_identity_hash(), module.name.clone());
            registry.modules.insert(module.name.clone(), global);
        });
    }

    let Some(root) = REGISTRY.with_borrow(|registry| registry.modules.get(main).cloned()) else {
        return Err(LoadError::MissingMain(main.to_owned()));
    };
    let root = v8::Local::new(tc, &root);
    if root.instantiate_module(tc, resolve) != Some(true) {
        failure!(tc, main);
    }

    let Some(evaluated) = root.evaluate(tc) else {
        failure!(tc, main);
    };
    tc.perform_microtask_checkpoint();
    if tc.has_terminated() {
        return Err(LoadError::Terminated(main.to_owned()));
    }

    if let Ok(promise) = v8::Local::<v8::Promise>::try_from(evaluated) {
        match promise.state() {
            v8::PromiseState::Fulfilled => {}
            v8::PromiseState::Rejected => {
                let reason = promise.result(tc);
                return Err(LoadError::Script {
                    module: main.to_owned(),
                    message: describe(tc, reason),
                });
            }
            v8::PromiseState::Pending => {
                return Err(LoadError::PendingAwait(main.to_owned()));
            }
        }
    }

    let namespace = root.get_module_namespace();
    let Ok(namespace) = v8::Local::<v8::Object>::try_from(namespace) else {
        return Err(LoadError::Allocation(main.to_owned()));
    };
    if !exports_handlers(tc, namespace) {
        return Err(LoadError::NoHandler(main.to_owned()));
    }
    Ok(v8::Global::new(tc, namespace))
}

// A main module exports an object of handlers as its default, or classes
// that durables run, or both.
fn exports_handlers(scope: &v8::PinScope<'_, '_>, namespace: v8::Local<v8::Object>) -> bool {
    let Some(names) = namespace.get_own_property_names(scope, Default::default()) else {
        return false;
    };
    (0..names.length()).any(|index| {
        let Some(name) = names.get_index(scope, index) else {
            return false;
        };
        let Some(value) = namespace.get(scope, name) else {
            return false;
        };
        if name.to_rust_string_lossy(scope) == "default" {
            value.is_object()
        } else {
            value.is_function()
        }
    })
}

// An exception as a script author reads it: its stack when it has one.
pub(crate) fn describe(scope: &v8::PinScope<'_, '_>, exception: v8::Local<v8::Value>) -> String {
    if let Ok(object) = v8::Local::<v8::Object>::try_from(exception)
        && let Some(key) = v8::String::new(scope, "stack")
        && let Some(stack) = object.get(scope, key.into())
        && stack.is_string()
    {
        return stack.to_rust_string_lossy(scope);
    }
    exception.to_rust_string_lossy(scope)
}

// V8 asks for the module an import names while it links the main module.
// `callback_scope!` expands to unsafe blocks in the v8 crate, where this
// crate's lint may not reach them, so an expectation could go unfulfilled.
#[allow(
    unsafe_code,
    reason = "a module resolve callback opens its scope with callback_scope!"
)]
fn resolve<'s>(
    context: v8::Local<'s, v8::Context>,
    specifier: v8::Local<'s, v8::String>,
    _attributes: v8::Local<'s, v8::FixedArray>,
    referrer: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Module>> {
    // SAFETY: V8 calls this only from `instantiate_module`, on the isolate's
    // thread with `context` entered, which is what a callback scope needs.
    v8::callback_scope!(unsafe scope, context);
    let specifier = specifier.to_rust_string_lossy(scope);
    let found = REGISTRY.with_borrow(|registry| {
        let referrer = registry.names.get(&referrer.get_identity_hash())?;
        let name = resolve_name(referrer, &specifier)?;
        registry.modules.get(&name).cloned()
    });
    if let Some(module) = found {
        Some(v8::Local::new(scope, &module))
    } else {
        let message = format!(
            "cannot import {specifier}: a script imports only its own modules by relative path"
        );
        if let Some(message) = v8::String::new(scope, &message) {
            let error = v8::Exception::type_error(scope, message);
            scope.throw_exception(error);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_an_import_resolves_relative_to_its_module() {
        assert_eq!(
            resolve_name("index.js", "./lib.js").as_deref(),
            Some("lib.js")
        );
        assert_eq!(
            resolve_name("lib/a.js", "../b/c.js").as_deref(),
            Some("b/c.js")
        );
        assert_eq!(
            resolve_name("lib/a.js", "/top.js").as_deref(),
            Some("top.js")
        );
        assert_eq!(resolve_name("index.js", "../escape.js"), None);
        assert_eq!(resolve_name("index.js", "lodash"), None);
    }
}
