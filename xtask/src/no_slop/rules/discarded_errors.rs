use syn::{
    Expr, ExprMethodCall, File, Pat,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
            if discards_error(call) && !self.context.is_test(call.method.span()) {
                self.findings.push(self.context.report(
                    "no-discarded-error",
                    call.method.span(),
                    "error mapping drops the original error",
                    "Keep it as the new error's source with `with_source`, or say in a local exception why it carries nothing worth keeping.",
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

fn discards_error(call: &ExprMethodCall) -> bool {
    if call.method != "map_err" || call.args.len() != 1 {
        return false;
    }

    let Expr::Closure(closure) = &call.args[0] else {
        return false;
    };
    closure.inputs.len() == 1
        && match &closure.inputs[0] {
            Pat::Wild(_) => true,
            Pat::Type(typed) => matches!(*typed.pat, Pat::Wild(_)),
            _ => false,
        }
}
