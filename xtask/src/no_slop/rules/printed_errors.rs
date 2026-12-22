use std::mem;

use proc_macro2::{Span, TokenTree};
use syn::{
    Arm, Expr, ExprCall, ExprClosure, ExprIf, ExprMethodCall, ExprWhile, File, LitStr, Macro, Pat,
    parse2,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use super::{
    error_support::{Argument, placeholders, split_commas, unwrapped},
    path_name,
};
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// Methods of `Result` that hand the error to a closure.
const ERROR_CLOSURES: &[&str] = &[
    "inspect_err",
    "is_err_and",
    "map_err",
    "map_or_else",
    "or_else",
    "unwrap_or_else",
];

// The constructors of `capsid_core::failure_constructors!`.
const CONSTRUCTORS: &[&str] = &[
    "busy",
    "conflict",
    "corrupt",
    "denied",
    "failure",
    "internal",
    "invalid",
    "not_found",
    "precondition_failed",
    "quota_exceeded",
    "storage_full",
    "timed_out",
    "unauthenticated",
    "unsupported",
];

const FORMAT_MACROS: &[&str] = &[
    "eprint",
    "eprintln",
    "error",
    "format",
    "format_args",
    "info",
    "print",
    "println",
    "warning",
    "write",
    "writeln",
];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    let mut check = Check {
        context,
        errors: Vec::new(),
        constructing: false,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

struct Check<'a> {
    context: &'a Context<'a>,

    // The names that hold an error where the visit stands.
    errors: Vec<String>,

    constructing: bool,

    findings: Vec<Diagnostic>,
}

impl Check<'_> {
    fn binding(&mut self, names: Vec<String>, visit: impl FnOnce(&mut Self)) {
        let outer = self.errors.len();
        self.errors.extend(names);
        visit(self);
        self.errors.truncate(outer);
    }

    fn is_error(&self, expr: &Expr) -> bool {
        matches!(
            unwrapped(expr),
            Expr::Path(path) if path.path.get_ident().is_some_and(|ident| self.names(&ident.to_string()))
        )
    }

    fn names(&self, name: &str) -> bool {
        self.errors.iter().any(|error| error == name)
    }

    fn report(&mut self, span: Span) {
        if self.context.is_test(span) {
            return;
        }

        self.findings.push(if self.constructing {
            self.context.report(
                "no-printed-error",
                span,
                "an error is printed into another error's message",
                "Leave it out of the message and add `.with_source(error)`; whoever reports the new error prints the cause after it.",
            )
        } else {
            self.context.report(
                "no-printed-error",
                span,
                "an error is turned into text without its causes",
                "Print `error.report()` from `capsid_core::ErrorReport`, `reason::of(&error)` for text that is stored or sent to the host, or pass the error on.",
            )
        });
    }

    // Whether a format argument prints an error, or its report inside another error.
    fn prints(&self, argument: &[TokenTree]) -> bool {
        match argument {
            [TokenTree::Ident(name)] => self.names(&name.to_string()),
            [TokenTree::Punct(reference), TokenTree::Ident(name)] => {
                reference.as_char() == '&' && self.names(&name.to_string())
            }
            [
                TokenTree::Ident(name),
                TokenTree::Punct(dot),
                TokenTree::Ident(method),
                TokenTree::Group(arguments),
            ] => {
                dot.as_char() == '.'
                    && arguments.stream().is_empty()
                    && self.names(&name.to_string())
                    && (method == "to_string" || (self.constructing && method == "report"))
            }
            _ => false,
        }
    }
}

impl<'ast> Visit<'ast> for Check<'_> {
    fn visit_arm(&mut self, arm: &'ast Arm) {
        self.binding(errors_in(&arm.pat), |check| visit::visit_arm(check, arm));
    }

    fn visit_expr_if(&mut self, expr: &'ast ExprIf) {
        self.binding(errors_in_condition(&expr.cond), |check| {
            check.visit_expr(&expr.cond);
            check.visit_block(&expr.then_branch);
        });
        if let Some((_, otherwise)) = &expr.else_branch {
            self.visit_expr(otherwise);
        }
    }

    fn visit_expr_while(&mut self, expr: &'ast ExprWhile) {
        self.binding(errors_in_condition(&expr.cond), |check| {
            visit::visit_expr_while(check, expr);
        });
    }

    // A closure or a block inside a constructor's argument still builds its message.
    fn visit_expr_call(&mut self, call: &'ast ExprCall) {
        self.visit_expr(&call.func);
        let outer = self.constructing;
        self.constructing = constructs_error(call);
        for argument in &call.args {
            self.visit_expr(argument);
        }

        self.constructing = outer;
    }

    fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
        let printed = call.args.is_empty()
            && (call.method == "to_string" || (self.constructing && call.method == "report"))
            && self.is_error(&call.receiver);
        if printed {
            self.report(call.span());
        }

        let outer = mem::replace(&mut self.constructing, false);
        self.visit_expr(&call.receiver);
        self.constructing = outer;

        let hands_error = ERROR_CLOSURES.iter().any(|name| call.method == name)
            || (call.method == "map" && is_err_call(&call.receiver));
        for (index, argument) in call.args.iter().enumerate() {
            match unwrapped(argument) {
                Expr::Closure(closure) if hands_error && index == 0 => {
                    self.binding(closure_error(closure), |check| {
                        check.visit_expr_closure(closure);
                    });
                }
                _ => self.visit_expr(argument),
            }
        }
    }

    fn visit_macro(&mut self, mac: &'ast Macro) {
        let name = path_name(&mac.path);
        if !FORMAT_MACROS.contains(&name.rsplit("::").next().unwrap_or(&name)) {
            return;
        }

        let parts = split_commas(mac.tokens.clone());
        let Some((position, literal)) = parts.iter().enumerate().find_map(|(index, part)| {
            let literal = parse2::<LitStr>(part.iter().cloned().collect()).ok()?;
            Some((index, literal))
        }) else {
            return;
        };
        let arguments = &parts[position + 1..];
        let mut next = 0;
        let printed = placeholders(&literal.value())
            .into_iter()
            .any(|placeholder| {
                let argument = match placeholder.argument {
                    Argument::Name(name) => {
                        let named = arguments.iter().find_map(|argument| match &argument[..] {
                            [
                                TokenTree::Ident(ident),
                                TokenTree::Punct(equals),
                                value @ ..,
                            ] if *ident == name && equals.as_char() == '=' => Some(value),
                            _ => None,
                        });
                        return named.map_or_else(
                            || self.names(&name) && prints_text(&placeholder.spec),
                            |value| self.prints(value) && prints_text(&placeholder.spec),
                        );
                    }
                    Argument::Index(index) => arguments.get(index),
                    Argument::Next => {
                        next += 1;
                        arguments.get(next - 1)
                    }
                };
                prints_text(&placeholder.spec)
                    && argument.is_some_and(|argument| self.prints(argument))
            });
        if printed {
            self.report(literal.span());
        }
    }
}

// `{:?}` is for developers, and `{:#}` prints the chain of an `anyhow` error.
fn prints_text(spec: &str) -> bool {
    !spec.contains(['?', '#'])
}

fn constructs_error(call: &ExprCall) -> bool {
    let Expr::Path(path) = unwrapped(&call.func) else {
        return false;
    };
    let mut segments = path.path.segments.iter().rev();
    let (Some(constructor), Some(owner)) = (segments.next(), segments.next()) else {
        return false;
    };
    let owner = owner.ident.to_string();
    CONSTRUCTORS.iter().any(|name| constructor.ident == name)
        && (owner.ends_with("Error") || owner == "Self")
        || (owner == "Failure" && constructor.ident == "new")
}

fn is_err_call(expr: &Expr) -> bool {
    matches!(unwrapped(expr), Expr::MethodCall(call) if call.method == "err" && call.args.is_empty())
}

fn closure_error(closure: &ExprClosure) -> Vec<String> {
    match closure.inputs.first() {
        Some(input) if closure.inputs.len() == 1 => names_in(input),
        _ => Vec::new(),
    }
}

fn names_in(pattern: &Pat) -> Vec<String> {
    match pattern {
        Pat::Ident(ident) => vec![ident.ident.to_string()],
        Pat::Type(typed) => names_in(&typed.pat),
        Pat::Reference(reference) => names_in(&reference.pat),
        _ => Vec::new(),
    }
}

fn errors_in(pattern: &Pat) -> Vec<String> {
    match pattern {
        Pat::TupleStruct(tuple) => {
            let error = tuple
                .path
                .segments
                .last()
                .is_some_and(|last| last.ident == "Err");
            tuple
                .elems
                .iter()
                .flat_map(|element| {
                    if error {
                        names_in(element)
                    } else {
                        errors_in(element)
                    }
                })
                .collect()
        }
        Pat::Tuple(tuple) => tuple.elems.iter().flat_map(errors_in).collect(),
        Pat::Or(or) => or.cases.iter().flat_map(errors_in).collect(),
        Pat::Paren(paren) => errors_in(&paren.pat),
        Pat::Reference(reference) => errors_in(&reference.pat),
        _ => Vec::new(),
    }
}

fn errors_in_condition(condition: &Expr) -> Vec<String> {
    match condition {
        Expr::Let(binding) => errors_in(&binding.pat),
        Expr::Binary(binary) => {
            let mut errors = errors_in_condition(&binary.left);
            errors.extend(errors_in_condition(&binary.right));
            errors
        }
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_errors_printed_into_errors_are_reported() {
        let code = r#"
fn load(path: &Path) -> Result<Config> {
    let a = read(path).map_err(|error| Error::invalid(format!("{path}: {error}")))?;
    let b = read(path).map_err(|cause| Error::internal(cause.to_string()))?;
    let c = read(path).map_err(|error| {
        StoreError::corrupt(format!("{}: {}", path, error.report()))
    })?;
    match read(path) {
        Err(error) => Err(Error::busy(reason(format!("the file: {}", error)))),
        Ok(config) => Ok(config),
    }
}
"#;
        let messages = findings(check, code);
        assert_eq!(messages.len(), 4);
        assert_eq!(
            messages[0],
            "an error is printed into another error's message"
        );
    }

    #[test]
    fn test_text_without_causes_is_reported() {
        let code = r#"
fn run(log: &mut Log) {
    if let Err(error) = step() {
        diagnostic::error!("the step failed: {error}");
        log.reason = Some(error.to_string());
    }
    let text = step().err().map(|error| error.to_string());
}
"#;
        assert_eq!(findings(check, code).len(), 3);
    }

    #[test]
    fn test_sources_reports_and_other_values_are_accepted() {
        let code = r#"
fn load(path: &Path, error: &str) -> Result<Config> {
    let a = read(path).map_err(|error| Error::invalid(format!("{path}")).with_source(error))?;
    let b = read(path).map_err(|error| Error::invalid(format!("status {}", error.code())))?;
    if let Err(error) = step() {
        diagnostic::error!("the step failed: {}", error.report());
        debug(format!("{error:?}"));
        return Err(error);
    }
    Ok(format!("{error}"))
}

#[cfg(test)]
mod tests {
    fn text() -> Option<String> { step().err().map(|error| error.to_string()) }
}
"#;
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
