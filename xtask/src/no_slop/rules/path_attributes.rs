use syn::{
    File, ItemMod,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_mod(&mut self, module: &'ast ItemMod) {
            if let Some(attribute) = module
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("path"))
            {
                self.findings.push(self.context.report(
                    "no-path-attributes",
                    attribute.pound_token.span,
                    format!("module `{}` is loaded from a `#[path]` file", module.ident),
                    "Move the file to the module's conventional location, such as name/tests.rs.",
                ));
            }

            visit::visit_item_mod(self, module);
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
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_a_path_attribute_on_a_module_is_reported() {
        let found = findings(
            check,
            "#[cfg(test)]\n#[path = \"archive_tests.rs\"]\nmod tests;\n",
        );
        assert_eq!(found.len(), 1);
    }

    #[test]
    fn test_a_conventional_module_is_accepted() {
        assert_eq!(
            findings(check, "#[cfg(test)]\nmod tests;\nmod inline {}\n"),
            [] as [String; 0]
        );
    }
}
