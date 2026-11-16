use syn::{
    Expr, ExprCall, File, Lit,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    // Example programs are fixtures that report failures to their driver as text.
    if context
        .path
        .components()
        .any(|component| component.as_os_str() == "examples")
    {
        return Vec::new();
    }

    struct Check<'a> {
        context: &'a Context<'a>,
        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_call(&mut self, call: &'ast ExprCall) {
            if is_io_error_other(&call.func)
                && call.args.len() == 1
                && is_message(&call.args[0])
                && !self.context.is_test(call.span())
            {
                self.findings.push(self.context.report(
                    "no-literal-io-errors",
                    call.span(),
                    "`io::Error::other` with a written message hides a domain error as I/O",
                    "Return the crate's typed error, or keep the I/O error that caused the failure.",
                ));
            }

            visit::visit_expr_call(self, call);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn is_io_error_other(function: &Expr) -> bool {
    let Expr::Path(path) = function else {
        return false;
    };
    let names: Vec<_> = path
        .path
        .segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect();
    names.ends_with(&["io".to_owned(), "Error".to_owned(), "other".to_owned()])
}

fn is_message(argument: &Expr) -> bool {
    match argument {
        Expr::Lit(literal) => matches!(literal.lit, Lit::Str(_)),
        Expr::Macro(call) => call.mac.path.is_ident("format"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_a_written_message_is_reported() {
        let code = r#"fn run() -> std::io::Result<()> {
    Err(io::Error::other("builder snapshot changed owners"))?;
    Err(std::io::Error::other(format!("missing {name}")))
}
"#;
        assert_eq!(findings(check, code).len(), 2);
    }

    #[test]
    fn test_a_wrapped_error_and_test_code_are_accepted() {
        let code = r#"fn run() -> std::io::Result<()> {
    Err(io::Error::other(error))
}

#[cfg(test)]
mod tests {
    fn fake() -> std::io::Error { io::Error::other("injected") }
}
"#;
        assert!(findings(check, code).is_empty());
    }
}
