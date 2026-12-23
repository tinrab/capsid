use syn::{
    File, ImplItemFn, ItemFn, Path, TraitItemFn,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,

        bodies: usize,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_fn(&mut self, item: &'ast ItemFn) {
            self.visit_signature(&item.sig);
            self.bodies += 1;
            self.visit_block(&item.block);
            self.bodies -= 1;
        }

        fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
            self.visit_signature(&item.sig);
            self.bodies += 1;
            self.visit_block(&item.block);
            self.bodies -= 1;
        }

        fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
            self.visit_signature(&item.sig);
            if let Some(block) = &item.default {
                self.bodies += 1;
                self.visit_block(block);
                self.bodies -= 1;
            }
        }

        fn visit_path(&mut self, path: &'ast Path) {
            if self.bodies > 0
                && path.segments.len() >= 3
                && path.segments[0].ident == "crate"
                && !self.context.is_test(path.span())
            {
                self.findings.push(self.context.report(
                    "no-inline-crate-paths",
                    path.span(),
                    "a `crate::` path is written inside a function body",
                    "Import the item at the top of the module and name it there.",
                ));
            }

            visit::visit_path(self, path);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
        bodies: 0,
    };
    check.visit_file(file);
    check.findings
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_crate_paths_in_bodies_are_reported() {
        let code = r"fn run() {
    let store = crate::store::Store::open();
    let limit: crate::limits::Limit = store.limit();
}

impl Worker {
    fn start(&self) { crate::runtime::spawn(self); }
}

trait Probe {
    fn probe(&self) -> bool { crate::health::check() }
}
";
        assert_eq!(findings(check, code).len(), 4);
    }

    #[test]
    fn test_signatures_imports_short_paths_and_tests_are_accepted() {
        let code = r"use crate::store::Store;

fn run(store: crate::store::Store) -> crate::store::Limit {
    use crate::limits::Limit;
    let error: crate::Error = store.error();
    Store::open()
}

#[cfg(test)]
mod tests {
    fn fake() { crate::store::Store::open(); }
}
";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
