use std::path::Path;

use syn::{
    Expr, ExprCall, File,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// The one helper that builds a runtime for code outside an entry point.
const HELPER: &str = "crates/capsid-daemon/src/runtime.rs";

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_call(&mut self, call: &'ast ExprCall) {
            if builds_runtime(call) && !self.context.is_test(call.span()) {
                self.findings.push(self.context.report(
                    "no-runtime-builder",
                    call.span(),
                    "a Tokio runtime is built outside an entry point",
                    "Build runtimes in `main`, or run the future through the daemon's `runtime::block_on`; explain any other runtime with a local exception.",
                ));
            }

            visit::visit_expr_call(self, call);
        }
    }

    if allowed(context.path) {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn allowed(path: &Path) -> bool {
    path == Path::new(HELPER)
        || path.file_name().is_some_and(|name| name == "main.rs")
        || path.components().any(|component| {
            matches!(
                component.as_os_str().to_str(),
                Some("tests" | "examples" | "benches")
            )
        })
}

fn builds_runtime(call: &ExprCall) -> bool {
    let Expr::Path(path) = &*call.func else {
        return false;
    };
    let mut segments = path.path.segments.iter().rev();
    let (Some(constructor), Some(owner)) = (segments.next(), segments.next()) else {
        return false;
    };
    (owner.ident == "Builder"
        && (constructor.ident == "new_current_thread" || constructor.ident == "new_multi_thread"))
        || (owner.ident == "Runtime" && constructor.ident == "new")
}
