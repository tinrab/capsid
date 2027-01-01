use syn::{
    File, ItemMod,
    ext::IdentExt as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_mod(&mut self, item: &'ast ItemMod) {
            let name = item.ident.unraw().to_string();
            if matches!(
                name.as_str(),
                "utils" | "util" | "helpers" | "helper" | "common" | "misc"
            ) && !self.context.is_test(item.ident.span())
            {
                self.findings.push(self.context.report(
                    "no-vague-module-names",
                    item.ident.span(),
                    format!("module name `{name}` does not identify a responsibility"),
                    "Name the domain concept its items share, or move them next to the code that uses them.",
                ));
            }

            visit::visit_item_mod(self, item);
        }
    }
    if context.path.components().any(|component| {
        matches!(
            component.as_os_str().to_str(),
            Some("tests" | "examples" | "benches")
        )
    }) {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}
