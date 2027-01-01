use syn::{
    ExprLit, File, ImplItemConst, ItemConst, ItemStatic, Lit,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// The verb of a statement and the words that may follow it; any word may when
// none is listed. `PRAGMA`, `BEGIN`, `COMMIT`, and the like stay where they run.
const STATEMENTS: &[(&str, &[&str])] = &[
    ("ALTER", &["TABLE"]),
    (
        "CREATE",
        &[
            "INDEX", "TABLE", "TEMP", "TRIGGER", "UNIQUE", "VIEW", "VIRTUAL",
        ],
    ),
    ("DELETE", &["FROM"]),
    ("DROP", &["INDEX", "TABLE", "TRIGGER", "VIEW"]),
    ("INSERT", &["INTO", "OR"]),
    ("REPLACE", &["INTO"]),
    ("SELECT", &[]),
    ("UPDATE", &[]),
    ("WITH", &[]),
];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_const(&mut self, _: &'ast ItemConst) {}

        fn visit_impl_item_const(&mut self, _: &'ast ImplItemConst) {}

        fn visit_item_static(&mut self, _: &'ast ItemStatic) {}

        fn visit_expr_lit(&mut self, literal: &'ast ExprLit) {
            if let Lit::Str(text) = &literal.lit
                && is_statement(&text.value())
                && !self.context.is_test(text.span())
            {
                self.findings.push(self.context.report(
                    "no-inline-sql",
                    text.span(),
                    "an SQL statement is written where it runs",
                    "Name it as a constant, such as `PUT_X`, `INSERT_X`, `UPDATE_X`, `DELETE_X`, `X_BY_ID`, or `LIST_X`, next to the module's other statements.",
                ));
            }

            visit::visit_expr_lit(self, literal);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn is_statement(text: &str) -> bool {
    text.split(';').any(|statement| {
        let mut words = statement.split_whitespace();
        let (Some(verb), Some(next)) = (words.next(), words.next()) else {
            return false;
        };
        STATEMENTS.iter().any(|(name, followers)| {
            *name == verb && (followers.is_empty() || followers.contains(&next))
        })
    })
}
