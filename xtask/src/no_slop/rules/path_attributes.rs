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
