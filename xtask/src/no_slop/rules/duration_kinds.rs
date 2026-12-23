use proc_macro2::Ident;
use syn::{
    File, ImplItemConst, ItemConst, ItemStatic, Type,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const KINDS: &[&str] = &[
    "_TIMEOUT",
    "_INTERVAL",
    "_DELAY",
    "_GRACE",
    "_TTL",
    "_MARGIN",
];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl Check<'_> {
        fn constant(&mut self, ident: &Ident, ty: &Type) {
            let name = ident.to_string();
            if is_duration(ty) && !KINDS.iter().any(|kind| name.ends_with(kind)) {
                self.findings.push(self.context.report(
                    "no-unnamed-duration-kind",
                    ident.span(),
                    format!("the name of the duration `{name}` doesn't say its subject and its kind"),
                    "End the name in `_TIMEOUT` for the longest wait, `_INTERVAL` for repeated work, `_DELAY` for a pause before trying again, `_GRACE` for the time something may still take after it should have ended, `_TTL` for a lifetime, or `_MARGIN` for a clock or renewal margin.",
                ));
            }
        }
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_const(&mut self, item: &'ast ItemConst) {
            self.constant(&item.ident, &item.ty);
            visit::visit_item_const(self, item);
        }

        fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
            self.constant(&item.ident, &item.ty);
            visit::visit_impl_item_const(self, item);
        }

        fn visit_item_static(&mut self, item: &'ast ItemStatic) {
            self.constant(&item.ident, &item.ty);
            visit::visit_item_static(self, item);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn is_duration(ty: &Type) -> bool {
    matches!(
        ty,
        Type::Path(path) if path.path.segments.last().is_some_and(|last| last.ident == "Duration")
    )
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_durations_without_a_subject_and_a_kind_are_reported() {
        let code = r"
const ACCEPT_POLL: Duration = Duration::from_millis(50);
const TIMEOUT: Duration = Duration::from_secs(5);
static LEASE: time::Duration = time::Duration::from_secs(30);
impl Worker { const HOLD: Duration = Duration::from_secs(1); }
fn wait() { const LOCAL_WAIT: Duration = Duration::from_secs(2); }
";
        assert_eq!(findings(check, code).len(), 5);
    }

    #[test]
    fn test_agreed_kinds_and_other_types_are_accepted() {
        let code = r"
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);
const TICKET_TTL: Duration = Duration::from_secs(30);
const RENEWAL_MARGIN: Duration = Duration::from_secs(30);
const MAX_CONNECTIONS: usize = 64;
";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
