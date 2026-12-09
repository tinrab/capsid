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

fn unwrapped(mut expr: &Expr) -> &Expr {
    loop {
        expr = match expr {
            Expr::Paren(paren) => &paren.expr,
            Expr::Group(group) => &group.expr,
            _ => return expr,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_clamped_conversions_are_reported() {
        let code = r"
fn clamp(value: u64, length: usize) {
    let a = u32::try_from(value).unwrap_or(u32::MAX);
    let b: i64 = value.try_into().unwrap_or(i64::MAX);
    let c = u16::try_from(length).ok().unwrap_or(u16::MAX);
    let d = i32::try_from(value).unwrap_or_else(|_| i32::MIN);
}
";
        assert_eq!(findings(check, code).len(), 4);
    }

    #[test]
    fn test_other_fallbacks_and_tests_are_accepted() {
        let code = r"
fn fallback(value: u64, revision: u64) {
    let a = u32::try_from(value).unwrap_or(0);
    let b = NonZeroU64::new(revision).unwrap_or(NonZeroU64::MIN);
    let c = value.min(u64::from(u32::MAX));
}

#[cfg(test)]
mod tests {
    fn fixture(value: u64) -> u32 { u32::try_from(value).unwrap_or(u32::MAX) }
}
";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
