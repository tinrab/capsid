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
