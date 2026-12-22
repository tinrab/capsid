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

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_only_an_unchecked_exists_outside_tests_is_reported() {
        let code = r"
fn missing(path: &Path, statement: &mut Statement) -> Result<bool> {
    let a = path.join(NAME).exists();
    let b = path.try_exists()?;
    let c = statement.exists([1])?;
    Ok(a && b && c)
}

#[cfg(test)]
mod tests {
    fn kept(path: &Path) -> bool { path.exists() }
}
";
        assert_eq!(findings(check, code).len(), 1);
    }
}
