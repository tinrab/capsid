use syn::{File, ItemMod, spanned::Spanned as _, visit::Visit};

use crate::no_slop::{
    context::{Context, test_attributes},
    diagnostic::Diagnostic,
};

const MAX_LINES: usize = 120;

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_mod(&mut self, module: &'ast ItemMod) {
            let Some((_, items)) = &module.content else {
                return;
            };
            if !test_attributes(&module.attrs) {
                for item in items {
                    self.visit_item(item);
                }
                return;
            }

            let lines = module.span().end().line - module.mod_token.span.start().line + 1;
            if lines > MAX_LINES {
                self.findings.push(self.context.report(
                    "no-long-inline-tests",
                    module.ident.span(),
                    format!("an inline test module of {lines} lines hides the code above it"),
                    "Declare `#[cfg(test)] mod tests;` and move the tests to `name/tests.rs`.",
                ));
            }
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
    use super::{MAX_LINES, check};
    use crate::no_slop::testing::findings;

    fn module(lines: usize) -> String {
        format!(
            "#[cfg(test)]\nmod tests {{\n{}}}\n",
            "const A: u8 = 1;\n".repeat(lines - 2)
        )
    }

    #[test]
    fn test_a_module_is_reported_over_the_limit() {
        assert_eq!(findings(check, &module(MAX_LINES)), [] as [String; 0]);
        assert_eq!(findings(check, &module(MAX_LINES + 1)).len(), 1);
    }
}
