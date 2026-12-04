use std::path::{Component, Path};

use syn::{
    Attribute, Expr, ExprMethodCall, ExprTry, File, GenericArgument, ItemType, LitStr, Macro,
    PathArguments, Token, Type, TypePath,
    punctuated::Punctuated,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// Capsid's own conventions, from the "Project conventions" of the style guide.

const DERIVE_ORDER: &[&str] = &[
    "Debug",
    "Clone",
    "Copy",
    "Default",
    "PartialEq",
    "Eq",
    "PartialOrd",
    "Ord",
    "Hash",
    "Serialize",
    "Deserialize",
];

// Programs whose standard streams are their interface or their log.
const PRINTING_CRATES: &[&str] = &[
    "capsid",
    "capsid-agent",
    "capsid-builder",
    "capsid-workspace",
    "xtask",
];

const ROUTE_TABLE: &str = "capsid-model/src/api/";

pub(crate) fn check_derive_order(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_attribute(&mut self, attribute: &'ast Attribute) {
            if attribute.path().is_ident("derive")
                && let Ok(paths) =
                    attribute.parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated)
            {
                let ranks: Vec<usize> = paths
                    .iter()
                    .filter_map(|path| path.segments.last())
                    .map(|segment| {
                        DERIVE_ORDER
                            .iter()
                            .position(|name| segment.ident == name)
                            .unwrap_or(DERIVE_ORDER.len())
                    })
                    .collect();
                if !ranks.is_sorted() {
                    self.findings.push(self.context.report(
                        "require-derive-order",
                        attribute.span(),
                        "derives are out of the workspace order",
                        "Order derives as Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, then the rest.",
                    ));
                }
            }

            visit::visit_attribute(self, attribute);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

pub(crate) fn check_test_results(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_type(&mut self, item: &'ast ItemType) {
            if (item.ident == "Result" || item.ident == "TestResult") && boxes_errors(&item.ty) {
                self.findings.push(self.context.report(
                    "require-shared-test-result",
                    item.ident.span(),
                    "test `Result` alias declared outside the crate's testing module",
                    "Import the alias from the crate's `testing` module instead of declaring another.",
                ));
            }

            visit::visit_item_type(self, item);
        }
    }

    if testing_module(context.path) {
        return Vec::new();
    }
    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

pub(crate) fn check_store_results(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_type_path(&mut self, ty: &'ast TypePath) {
            if let Some(segment) = ty.path.segments.last()
                && segment.ident == "Result"
                && let PathArguments::AngleBracketed(arguments) = &segment.arguments
                && arguments.args.len() == 2
                && matches!(
                    arguments.args.last(),
                    Some(GenericArgument::Type(Type::Path(error)))
                        if error.path.segments.last().is_some_and(|last| last.ident == "StoreError")
                )
            {
                self.findings.push(self.context.report(
                    "require-store-result",
                    ty.span(),
                    "`Result<T, StoreError>` spells out the storage result alias",
                    "Use `capsid_database::Result<T>`.",
                ));
            }

            visit::visit_type_path(self, ty);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

pub(crate) fn check_printing(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_macro(&mut self, mac: &'ast Macro) {
            let printing = ["println", "eprintln", "print", "eprint"]
                .iter()
                .any(|name| mac.path.is_ident(name));
            if printing && !self.context.is_test(mac.path.span()) {
                self.findings.push(self.context.report(
                    "no-library-printing",
                    mac.path.span(),
                    "a library writes to a standard stream",
                    "Report background failures through `capsid_host::diagnostic`, and return everything else to the caller.",
                ));
            }

            visit::visit_macro(self, mac);
        }
    }

    if !library_source(context.path) {
        return Vec::new();
    }
    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

pub(crate) fn check_route_literals(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_lit_str(&mut self, literal: &'ast LitStr) {
            if literal.value().starts_with("/v1/") && !self.context.is_test(literal.span()) {
                self.findings.push(self.context.report(
                    "no-literal-routes",
                    literal.span(),
                    "API path written outside the route table",
                    "Declare the path in `capsid_model::api::route` and use its constant or builder.",
                ));
            }
        }
    }

    if context.path.starts_with(ROUTE_TABLE) {
        return Vec::new();
    }
    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

pub(crate) fn check_poison(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl Check<'_> {
        fn report(&mut self, call: &ExprMethodCall) {
            if !self.context.is_test(call.method.span()) {
                self.findings.push(self.context.report(
                    "no-poison-propagation",
                    call.method.span(),
                    "a poisoned lock fails every later holder",
                    "Lock through `capsid_host::lock`, `read`, or `write`, or `capsid_guest::lock`, which continue with the guarded value.",
                ));
            }
        }
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
            if matches!(
                call.method.to_string().as_str(),
                "unwrap" | "expect" | "map_err"
            ) && let Some(lock) = lock_call(&call.receiver)
            {
                self.report(lock);
            }

            visit::visit_expr_method_call(self, call);
        }

        fn visit_expr_try(&mut self, expr: &'ast ExprTry) {
            if let Some(lock) = lock_call(&expr.expr) {
                self.report(lock);
            }

            visit::visit_expr_try(self, expr);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn lock_call(expr: &Expr) -> Option<&ExprMethodCall> {
    match expr {
        Expr::MethodCall(call)
            if call.args.is_empty()
                && matches!(call.method.to_string().as_str(), "lock" | "read" | "write") =>
        {
            Some(call)
        }
        _ => None,
    }
}

fn boxes_errors(ty: &Type) -> bool {
    struct Boxed(bool);

    impl<'ast> Visit<'ast> for Boxed {
        fn visit_type_path(&mut self, ty: &'ast TypePath) {
            self.0 |= ty
                .path
                .segments
                .last()
                .is_some_and(|last| last.ident == "Box");
            visit::visit_type_path(self, ty);
        }
    }

    let mut boxed = Boxed(false);
    boxed.visit_type(ty);
    boxed.0
}

fn testing_module(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name == "testing.rs")
        || path
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|name| name == "testing")
}

fn library_source(path: &Path) -> bool {
    let mut components = path.components().filter_map(|component| match component {
        Component::Normal(name) => name.to_str(),
        _ => None,
    });
    let (Some(package), Some("src")) = (components.next(), components.next()) else {
        return false;
    };
    let file = path.file_name().and_then(|name| name.to_str());
    !PRINTING_CRATES.contains(&package) && file != Some("main.rs") && !path.starts_with("examples")
}

#[cfg(test)]
mod tests {
    use super::{
        check_derive_order, check_poison, check_printing, check_route_literals,
        check_store_results, check_test_results,
    };
    use crate::no_slop::testing::{findings, findings_in};

    #[test]
    fn test_derives_out_of_order_are_reported() {
        let code = "#[derive(Clone, Debug)]\nstruct A;\n#[derive(Debug, Clone, thiserror::Error)]\nstruct B;\n";
        assert_eq!(findings(check_derive_order, code).len(), 1);
    }

    #[test]
    fn test_a_test_result_alias_outside_testing_is_reported() {
        let code =
            "type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;\n";
        assert_eq!(findings(check_test_results, code).len(), 1);
        assert!(findings_in(check_test_results, "capsid-host/src/testing.rs", code).is_empty());
    }

    #[test]
    fn test_a_spelled_out_store_result_is_reported() {
        let code = "fn read() -> Result<u64, StoreError> { todo!() }\nfn ok() -> Result<u64> { todo!() }\n";
        assert_eq!(findings(check_store_results, code).len(), 1);
    }

    #[test]
    fn test_printing_is_reported_only_in_libraries() {
        let code = "fn run() { eprintln!(\"done\"); }\n";
        assert_eq!(
            findings_in(check_printing, "capsid-host/src/run.rs", code).len(),
            1
        );
        assert!(findings_in(check_printing, "capsid/src/run.rs", code).is_empty());
        assert!(findings_in(check_printing, "capsid-daemon/src/main.rs", code).is_empty());
    }

    #[test]
    fn test_route_literals_are_reported_outside_the_route_table() {
        let code = "const PATH: &str = \"/v1/instances\";\n";
        assert_eq!(
            findings_in(check_route_literals, "capsid-api/src/lib.rs", code).len(),
            1
        );
        assert!(
            findings_in(check_route_literals, "capsid-model/src/api/route.rs", code).is_empty()
        );
    }

    #[test]
    fn test_propagating_a_poisoned_lock_is_reported() {
        let code = "fn run() { state.lock().unwrap(); routes.read().map_err(|_| fail())?; lock(&state); }\n";
        assert_eq!(findings(check_poison, code).len(), 2);
    }
}
