use syn::{
    Expr, ExprMethodCall, File,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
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
                    "Lock through `capsid_core::sync::lock`, `read`, or `write`, which continue with the guarded value.",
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

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_propagating_a_poisoned_lock_is_reported() {
        let code = "fn run() { state.lock().unwrap(); routes.read().map_err(|_| fail())?; connection.write()?; lock(&state); }\n";
        assert_eq!(findings(check, code).len(), 2);
    }
}
