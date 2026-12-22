use syn::{File, Item, ItemMod};

use super::visit_modules;
use crate::no_slop::{
    context::{Context, test_attributes},
    diagnostic::Diagnostic,
};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    let mut findings = Vec::new();
    visit_modules(&file.items, &mut |items| {
        let head = items
            .iter()
            .position(|item| {
                !matches!(item, Item::Use(_))
                    && !matches!(item, Item::Mod(module) if module.content.is_none())
            })
            .unwrap_or(items.len());
        let items = &items[..head];
        let Some(first_import) = items.iter().position(|item| matches!(item, Item::Use(_))) else {
            return;
        };
        for item in &items[first_import..] {
            if let Item::Mod(module) = item
                && module.content.is_none()
                && !is_test_only(module)
            {
                findings.push(context.report(
                    "require-mods-before-imports",
                    module.ident.span(),
                    "`mod` declarations must come before the module's imports",
                    "Move this declaration above the first `use`.",
                ));
            }
        }
    });
    findings
}

fn is_test_only(module: &ItemMod) -> bool {
    test_attributes(&module.attrs)
}
