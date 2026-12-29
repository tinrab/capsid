use std::path::Path;

use syn::{
    BinOp, Expr, ExprBinary, ExprMethodCall, File, Lit,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const UNIT_FACTORS: &[u64] = &[
    1_000,
    1_000_000,
    1_000_000_000,
    1_024,
    1_048_576,
    1_073_741_824,
];

// Defines the units.
const UNITS: &str = "crates/capsid-core/src/units.rs";

const SCALING_METHODS: &[&str] = &[
    "saturating_mul",
    "checked_mul",
    "wrapping_mul",
    "overflowing_mul",
    "saturating_div",
    "checked_div",
    "wrapping_div",
    "div_ceil",
    "div_euclid",
];

const HELP: &str = "Scale by a named unit, such as `SECOND_MS` or `MIB` from `capsid_core::units`, or keep the value a `Duration` and convert it with `capsid_core::millis`.";

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl Check<'_> {
        fn report(&mut self, expr: &Expr) {
            if !self.context.is_test(expr.span()) {
                self.findings.push(self.context.report(
                    "no-unit-literal-math",
                    expr.span(),
                    "a unit conversion scales by a written factor",
                    HELP,
                ));
            }
        }
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_expr_binary(&mut self, expr: &'ast ExprBinary) {
            let scales = matches!(
                expr.op,
                BinOp::Mul(_) | BinOp::Div(_) | BinOp::MulAssign(_) | BinOp::DivAssign(_)
            );
            if scales {
                for operand in [&*expr.left, &*expr.right] {
                    if is_unit_factor(operand) {
                        self.report(operand);
                    }
                }
            }

            visit::visit_expr_binary(self, expr);
        }

        fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
            if SCALING_METHODS.iter().any(|name| call.method == name)
                && call.args.len() == 1
                && is_unit_factor(&call.args[0])
            {
                self.report(&call.args[0]);
            }

            visit::visit_expr_method_call(self, call);
        }
    }

    if context.path == Path::new(UNITS) {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn is_unit_factor(expr: &Expr) -> bool {
    let Expr::Lit(literal) = expr else {
        return false;
    };
    let Lit::Int(integer) = &literal.lit else {
        return false;
    };
    integer
        .base10_parse::<u64>()
        .is_ok_and(|value| UNIT_FACTORS.contains(&value))
}
