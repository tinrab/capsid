use syn::{
    Expr, ExprCall, File, Lit,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_call(&mut self, call: &'ast ExprCall) {
            if let Some(constructor) = written_io_error(call)
                && !self.context.is_test(call.span())
            {
                self.findings.push(self.context.report(
                    "no-literal-io-errors",
                    call.span(),
                    format!("`{constructor}` with a written message hides a domain error as I/O"),
                    "Return the crate's typed error, or keep the I/O error that caused the failure.",
                ));
            }

            visit::visit_expr_call(self, call);
        }
    }

    // Example programs are fixtures that report failures to their driver as text.
    if context
        .path
        .components()
        .any(|component| component.as_os_str() == "examples")
    {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn written_io_error(call: &ExprCall) -> Option<&'static str> {
    let names = segment_names(&call.func)?;
    let arguments: Vec<_> = call.args.iter().collect();
    match arguments.as_slice() {
        [message] if ends_with(&names, &["io", "Error", "other"]) && is_message(message) => {
            Some("io::Error::other")
        }
        [kind, message]
            if is_message(message)
                && (ends_with(&names, &["io", "Error", "new"])
                    || (ends_with(&names, &["Error", "new"]) && names_error_kind(kind))) =>
        {
            Some("io::Error::new")
        }
        _ => None,
    }
}

fn segment_names(expression: &Expr) -> Option<Vec<String>> {
    let Expr::Path(path) = expression else {
        return None;
    };
    Some(
        path.path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string())
            .collect(),
    )
}

fn ends_with(names: &[String], suffix: &[&str]) -> bool {
    names.len() >= suffix.len()
        && names[names.len() - suffix.len()..]
            .iter()
            .zip(suffix)
            .all(|(name, expected)| name == expected)
}

fn names_error_kind(kind: &Expr) -> bool {
    segment_names(kind).is_some_and(|names| names.iter().any(|name| name == "ErrorKind"))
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
    fn test_a_written_message_with_a_kind_is_reported() {
        let code = r#"fn run() -> std::io::Result<()> {
    Err(io::Error::new(io::ErrorKind::InvalidData, "frame too large"))?;
    Err(std::io::Error::new(kind, format!("missing {name}")))?;
    Err(Error::new(ErrorKind::NotFound, "no such peer"))
}
"#;
        assert_eq!(findings(check, code).len(), 3);
    }

    #[test]
    fn test_a_kind_with_a_wrapped_error_and_unrelated_constructors_are_accepted() {
        let code = r#"fn run() -> std::io::Result<()> {
    Err(io::Error::new(io::ErrorKind::InvalidData, error))?;
    let request = Request::new(Method::Get, "/v1/instances");
    Err(Error::new(Code::Invalid, "bad request"))
}
"#;
        assert_eq!(findings(check, code), [] as [String; 0]);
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
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
