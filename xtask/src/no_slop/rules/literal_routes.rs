use syn::{File, LitStr, visit::Visit};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const ROUTE_TABLE: &str = "capsid-model/src/api/";

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_lit_str(&mut self, literal: &'ast LitStr) {
            if literal.value().starts_with("/v1/") && !self.context.is_test(literal.span()) {
                self.findings.push(self.context.report(
                    "no-literal-routes",
                    literal.span(),
                    "API path written outside the route table",
                    "Declare the path in `capsid_model::api::route` and use its constant or builder.",
                ));
            }
        }
    }

    // xtask names the route prefix to look for it.
    if context.path.starts_with(ROUTE_TABLE) || context.path.starts_with("xtask") {
        return Vec::new();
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
    use crate::no_slop::testing::findings_in;

    #[test]
    fn test_route_literals_are_reported_outside_the_route_table() {
        let code = "const PATH: &str = \"/v1/instances\";\n";
        assert_eq!(findings_in(check, "capsid-api/src/lib.rs", code).len(), 1);
        assert_eq!(
            findings_in(check, "capsid-model/src/api/route.rs", code),
            [] as [String; 0]
        );
    }
}
