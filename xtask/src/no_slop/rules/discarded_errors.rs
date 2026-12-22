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

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_a_discarded_error_is_reported() {
        let code = r#"
fn parse(text: &str) -> Result<u64> {
    let a = text.parse::<u64>().map_err(|_| Error::invalid("not a number"))?;
    let b = text.parse::<u64>().map_err(|_: ParseIntError| Error::invalid("not a number"))?;
    Ok(a + b)
}
"#;
        assert_eq!(findings(check, code).len(), 2);
    }

    #[test]
    fn test_kept_errors_and_tests_are_accepted() {
        let code = r#"
fn parse(text: &str) -> Result<u64> {
    let a = text.parse::<u64>().map_err(|error| Error::invalid("not a number").with_source(error))?;
    let b = text.parse::<u64>().map_err(Error::from)?;
    Ok(a + b)
}

#[cfg(test)]
mod tests {
    fn parse(text: &str) -> Result<u64> { text.parse().map_err(|_| fail()) }
}
"#;
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
