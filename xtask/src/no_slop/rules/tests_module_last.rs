use syn::{Attribute, File, Item};

use super::visit_modules;
use crate::no_slop::{
    context::{Context, test_attributes},
    diagnostic::Diagnostic,
};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    let mut findings = Vec::new();
    visit_modules(&file.items, &mut |items| {
        let Some(tests) = items
            .iter()
            .position(|item| matches!(item, Item::Mod(module) if module.ident == "tests"))
        else {
            return;
        };
        if items[tests + 1..].iter().all(is_test_only) {
            return;
        }
        if let Item::Mod(module) = &items[tests] {
            findings.push(context.report(
                "require-tests-module-last",
                module.ident.span(),
                "`mod tests` must come after the module's other items",
                "Move `mod tests` to the end of the module.",
            ));
        }
    });
    findings
}

fn is_test_only(item: &Item) -> bool {
    let attributes: &[Attribute] = match item {
        Item::Mod(item) => &item.attrs,
        Item::Use(item) => &item.attrs,
        Item::Fn(item) => &item.attrs,
        Item::Struct(item) => &item.attrs,
        Item::Impl(item) => &item.attrs,
        _ => return false,
    };
    test_attributes(attributes)
}
