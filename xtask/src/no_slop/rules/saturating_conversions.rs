use syn::{
    Expr, ExprMethodCall, File,
    visit::{self, Visit},
};

use super::error_support::unwrapped;
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
            if clamps(call) && converts(&call.receiver) && !self.context.is_test(call.method.span())
            {
                self.findings.push(self.context.report(
                    "no-saturating-try-from",
                    call.method.span(),
                    "a failed integer conversion is replaced with the type's limit",
                    "Convert with the crate's `to_*` helper and return its out-of-range error; where saturating is the intended meaning, write it with `min` or `saturating_*` and say why.",
                ));
            }

            visit::visit_expr_method_call(self, call);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn clamps(call: &ExprMethodCall) -> bool {
    if call.args.len() != 1 {
        return false;
    }

    let fallback = &call.args[0];
    match call.method.to_string().as_str() {
        "unwrap_or" => is_limit(fallback),
        "unwrap_or_else" => {
            matches!(unwrapped(fallback), Expr::Closure(closure) if is_limit(&closure.body))
        }
        _ => false,
    }
}

fn converts(receiver: &Expr) -> bool {
    match unwrapped(receiver) {
        Expr::MethodCall(call) if call.method == "ok" && call.args.is_empty() => {
            converts(&call.receiver)
        }
        Expr::MethodCall(call) => call.method == "try_into",
        Expr::Call(call) => matches!(
            unwrapped(&call.func),
            Expr::Path(path) if path.path.segments.last().is_some_and(|last| last.ident == "try_from")
        ),
        _ => false,
    }
}

fn is_limit(expr: &Expr) -> bool {
    let Expr::Path(path) = unwrapped(expr) else {
        return false;
    };
    path.path.segments.len() >= 2
        && path
            .path
            .segments
            .last()
            .is_some_and(|last| last.ident == "MAX" || last.ident == "MIN")
}
