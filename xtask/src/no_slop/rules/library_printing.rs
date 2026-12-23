use std::path::{Component, Path};

use syn::{
    File, Macro,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// Programs whose standard streams are their interface or their log.
const PRINTING_CRATES: &[&str] = &[
    "capsid",
    "capsid-agent",
    "capsid-builder",
    "capsid-isolate",
    "capsid-workspace",
    "xtask",
];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_macro(&mut self, mac: &'ast Macro) {
            let printing = ["println", "eprintln", "print", "eprint"]
                .iter()
                .any(|name| mac.path.is_ident(name));
            if printing && !self.context.is_test(mac.path.span()) {
                self.findings.push(self.context.report(
                    "no-library-printing",
                    mac.path.span(),
                    "a library writes to a standard stream",
                    "Report background failures through `capsid_core::diagnostic`, and return everything else to the caller.",
                ));
            }

            visit::visit_macro(self, mac);
        }
    }

    if !library_source(context.path) {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn library_source(path: &Path) -> bool {
    let mut components = path.components().filter_map(|component| match component {
        Component::Normal(name) => name.to_str(),
        _ => None,
    });
    let (Some(package), Some("src")) = (components.next(), components.next()) else {
        return false;
    };
    let file = path.file_name().and_then(|name| name.to_str());
    !PRINTING_CRATES.contains(&package) && file != Some("main.rs") && !path.starts_with("examples")
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings_in;

    #[test]
    fn test_printing_is_reported_only_in_libraries() {
        let code = "fn run() { eprintln!(\"done\"); }\n";
        assert_eq!(findings_in(check, "capsid-host/src/run.rs", code).len(), 1);
        assert_eq!(
            findings_in(check, "capsid/src/run.rs", code),
            [] as [String; 0]
        );
        assert_eq!(
            findings_in(check, "capsid-daemon/src/main.rs", code),
            [] as [String; 0]
        );
    }
}
