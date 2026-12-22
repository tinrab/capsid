use syn::{
    File, Path, UseTree,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const HELP: &str = "Name the item from `crate::` instead of climbing two modules.";

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl Check<'_> {
        fn report(&mut self, span: proc_macro2::Span) {
            self.findings.push(self.context.report(
                "no-super-super-paths",
                span,
                "`super::super::` ties the path to the module's depth",
                HELP,
            ));
        }
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_path(&mut self, path: &'ast Path) {
            let mut segments = path.segments.iter();
            if let (Some(first), Some(second)) = (segments.next(), segments.next())
                && first.ident == "super"
                && second.ident == "super"
            {
                self.report(path.span());
            }

            visit::visit_path(self, path);
        }

        fn visit_use_tree(&mut self, tree: &'ast UseTree) {
            if let UseTree::Path(outer) = tree
                && outer.ident == "super"
                && climbs_again(&outer.tree)
            {
                self.report(outer.span());
                return;
            }

            visit::visit_use_tree(self, tree);
        }
    }

    fn climbs_again(tree: &UseTree) -> bool {
        match tree {
            UseTree::Path(inner) => inner.ident == "super",
            UseTree::Name(inner) => inner.ident == "super",
            UseTree::Group(group) => group.items.iter().any(climbs_again),
            UseTree::Rename(_) | UseTree::Glob(_) => false,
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
    fn test_super_super_in_imports_and_expressions_is_reported() {
        let code = "use super::super::store;\nfn run() { super::super::store::open(); }\n";
        assert_eq!(findings(check, code).len(), 2);
    }

    #[test]
    fn test_super_super_inside_an_import_group_is_reported() {
        let code = "use super::{super::store, sibling};\n";
        assert_eq!(findings(check, code).len(), 1);
    }

    #[test]
    fn test_a_single_super_and_crate_paths_are_accepted() {
        let code = "use super::store;\nuse crate::store::open;\nfn run() { super::open(); }\n";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
