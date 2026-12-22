use proc_macro2::Ident;
use syn::{
    Block, File, FnArg, ImplItemConst, ImplItemFn, ItemConst, ItemFn, ItemTrait, ItemType,
    PathSegment, Signature,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const SHARED_CRATE: &str = "capsid-core";

const UNIT_CONSTANTS: &[&str] = &["KIB", "MIB", "GIB"];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl Check<'_> {
        fn report(&mut self, ident: &Ident, what: &str) {
            self.findings.push(self.context.report(
                "no-shared-helper-copies",
                ident.span(),
                format!("{what} `{ident}` copies a helper that `capsid-core` provides"),
                "Use `capsid_core::sync::lock`, `capsid_core::IgnoreNotFound`, `capsid_core::is_default` (also for zero), `capsid_core::testing::Result`, or the `capsid_core::units` constants.",
            ));
        }

        fn function(&mut self, signature: &Signature, block: &Block, free: bool) {
            let name = signature.ident.to_string();
            let copied = match name.as_str() {
                "is_zero" | "is_default" => free,
                "lock" => locks_mutex(signature, block),
                _ => false,
            };

            if copied {
                self.report(&signature.ident, "function");
            }
        }
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_fn(&mut self, item: &'ast ItemFn) {
            self.function(&item.sig, &item.block, true);
            visit::visit_item_fn(self, item);
        }

        fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
            self.function(&item.sig, &item.block, false);
            visit::visit_impl_item_fn(self, item);
        }

        fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
            if item.ident == "IgnoreNotFound" {
                self.report(&item.ident, "trait");
            }

            visit::visit_item_trait(self, item);
        }

        fn visit_item_const(&mut self, item: &'ast ItemConst) {
            if UNIT_CONSTANTS.iter().any(|name| item.ident == name) {
                self.report(&item.ident, "constant");
            }

            visit::visit_item_const(self, item);
        }

        fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
            if UNIT_CONSTANTS.iter().any(|name| item.ident == name) {
                self.report(&item.ident, "constant");
            }

            visit::visit_impl_item_const(self, item);
        }

        fn visit_item_type(&mut self, item: &'ast ItemType) {
            if (item.ident == "Result" || item.ident == "TestResult") && boxes_errors(item) {
                self.report(&item.ident, "test alias");
            }

            visit::visit_item_type(self, item);
        }
    }

    if context.path.starts_with(SHARED_CRATE) {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

// A `lock` that takes a mutex or recovers from poisoning repeats
// `capsid_core::sync::lock`; one that delegates to it, or locks a file, does not.
fn locks_mutex(signature: &Signature, block: &Block) -> bool {
    let mut mentions = Mentions {
        name: "Mutex",
        found: false,
    };
    for input in &signature.inputs {
        if let FnArg::Typed(input) = input {
            mentions.visit_type(&input.ty);
        }
    }

    mentions.name = "PoisonError";
    mentions.visit_block(block);
    mentions.found
}

fn boxes_errors(item: &ItemType) -> bool {
    let mut mentions = Mentions {
        name: "Box",
        found: false,
    };
    mentions.visit_generics(&item.generics);
    mentions.visit_type(&item.ty);
    mentions.found
}

struct Mentions<'a> {
    name: &'a str,

    found: bool,
}

impl<'ast> Visit<'ast> for Mentions<'_> {
    fn visit_path_segment(&mut self, segment: &'ast PathSegment) {
        self.found |= segment.ident == self.name;
        visit::visit_path_segment(self, segment);
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::{findings, findings_in};

    #[test]
    fn test_copies_of_shared_helpers_are_reported() {
        let code = r"
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> { mutex.lock().unwrap_or_else(PoisonError::into_inner) }
fn is_zero(value: &u64) -> bool { *value == 0 }
fn is_default<T: Default + PartialEq>(value: &T) -> bool { *value == T::default() }
trait IgnoreNotFound<T> {}
const MIB: u64 = 1024 * 1024;
type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;
";
        assert_eq!(findings(check, code).len(), 6);
    }

    #[test]
    fn test_a_test_result_alias_in_a_testing_module_is_reported() {
        let code = "pub(crate) type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;\n";
        assert_eq!(
            findings_in(check, "capsid-raft/src/testing.rs", code).len(),
            1
        );
    }

    #[test]
    fn test_other_locks_and_aliases_are_accepted() {
        let code = r#"
type Result<T> = std::result::Result<T, Error>;
fn lock(root: &Path) -> Result<FileLock> { FileLock::acquire(root) }
impl Traffic {
    fn lock(&self) -> MutexGuard<'_, State> { capsid_core::sync::lock(&self.state) }
}
impl Project {
    fn is_default(&self) -> bool { self.name == "default" }
}
"#;
        assert_eq!(findings(check, code), [] as [String; 0]);
    }

    #[test]
    fn test_the_shared_crate_is_accepted() {
        let code = "pub const MIB: u64 = 1024 * KIB;\n";
        assert_eq!(
            findings_in(check, "capsid-core/src/units.rs", code),
            [] as [String; 0]
        );
    }
}
