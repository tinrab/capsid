use syn::{
    ExprMethodCall, File,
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
            if call.method == "exists"
                && call.args.is_empty()
                && !self.context.is_test(call.method.span())
            {
                self.findings.push(self.context.report(
                    "no-unchecked-exists",
                    call.method.span(),
                    "`exists` answers false for a path that can't be read",
                    "Ask with `try_exists()?`, or open the file and turn its absence into `None` with `ignore_not_found()`.",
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
