use syn::{
    Attribute, File, Token,
    punctuated::Punctuated,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const DERIVE_ORDER: &[&str] = &[
    "Debug",
    "Clone",
    "Copy",
    "Default",
    "PartialEq",
    "Eq",
    "PartialOrd",
    "Ord",
    "Hash",
    "Serialize",
    "Deserialize",
];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_attribute(&mut self, attribute: &'ast Attribute) {
            if attribute.path().is_ident("derive")
                && let Ok(paths) =
                    attribute.parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated)
            {
                let ranks: Vec<usize> = paths
                    .iter()
                    .filter_map(|path| path.segments.last())
                    .map(|segment| {
                        DERIVE_ORDER
                            .iter()
                            .position(|name| segment.ident == name)
                            .unwrap_or(DERIVE_ORDER.len())
                    })
                    .collect();
                if !ranks.is_sorted() {
                    self.findings.push(self.context.report(
                        "require-derive-order",
                        attribute.span(),
                        "derives are out of the workspace order",
                        "Order derives as Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, then the rest.",
                    ));
                }
            }

            visit::visit_attribute(self, attribute);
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
    fn test_derives_out_of_order_are_reported() {
        let code = "#[derive(Clone, Debug)]\nstruct A;\n#[derive(Debug, Clone, thiserror::Error)]\nstruct B;\n";
        assert_eq!(findings(check, code).len(), 1);
    }
}
