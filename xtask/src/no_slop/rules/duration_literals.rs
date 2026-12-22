use syn::{
    Expr, ExprCall, File, ImplItemConst, ItemConst, ItemStatic, Lit,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const CONSTRUCTORS: &[&str] = &[
    "from_secs",
    "from_millis",
    "from_micros",
    "from_nanos",
    "from_mins",
    "from_hours",
    "from_secs_f32",
    "from_secs_f64",
];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,

        constants: usize,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_const(&mut self, item: &'ast ItemConst) {
            self.constants += 1;
            visit::visit_item_const(self, item);
            self.constants -= 1;
        }

        fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
            self.constants += 1;
            visit::visit_impl_item_const(self, item);
            self.constants -= 1;
        }

        fn visit_item_static(&mut self, item: &'ast ItemStatic) {
            self.constants += 1;
            visit::visit_item_static(self, item);
            self.constants -= 1;
        }

        fn visit_expr_call(&mut self, call: &'ast ExprCall) {
            if self.constants == 0
                && is_literal_duration(call)
                && !self.context.is_test(call.span())
            {
                self.findings.push(self.context.report(
                    "no-inline-duration-literals",
                    call.span(),
                    "a literal duration is written inside a function body",
                    "Name it as a `Duration` constant next to the code that owns it.",
                ));
            }

            visit::visit_expr_call(self, call);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
        constants: 0,
    };
    check.visit_file(file);
    check.findings
}

fn is_literal_duration(call: &ExprCall) -> bool {
    let Expr::Path(path) = &*call.func else {
        return false;
    };
    let mut segments = path.path.segments.iter().rev();
    let (Some(constructor), Some(owner)) = (segments.next(), segments.next()) else {
        return false;
    };
    owner.ident == "Duration"
        && CONSTRUCTORS.iter().any(|name| constructor.ident == name)
        && call.args.len() == 1
        && matches!(&call.args[0], Expr::Lit(literal) if matches!(literal.lit, Lit::Int(_) | Lit::Float(_)))
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_a_literal_duration_in_a_function_is_reported() {
        let code = "fn wait() { sleep(Duration::from_millis(250)); }\n";
        assert_eq!(findings(check, code).len(), 1);
    }

    #[test]
    fn test_constants_computed_durations_and_tests_are_accepted() {
        let code = r"const POLL: Duration = Duration::from_millis(250);
static LIMIT: Duration = Duration::from_secs(5);
impl Worker { const GRACE: Duration = Duration::from_secs(1); }
fn wait(seconds: u64) {
    const LOCAL: Duration = Duration::from_secs(2);
    sleep(Duration::from_secs(seconds));
}

#[cfg(test)]
mod tests {
    fn fast() { sleep(Duration::from_millis(1)); }
}
";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
