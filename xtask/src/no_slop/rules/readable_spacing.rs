use proc_macro2::Span;
use syn::{
    Attribute, Block, Fields, File, ForeignItem, ImplItem, Item, ItemForeignMod, ItemImpl, ItemMod,
    ItemStruct, ItemTrait, Stmt, TraitItem,
    spanned::Spanned,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic, fix};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Group {
    Imports,
    Modules,
    Constants,
}

struct Check<'a> {
    context: &'a Context<'a>,

    findings: Vec<Diagnostic>,
}

fn has_blank_line(context: &Context<'_>, start: usize, end: usize) -> bool {
    let mut offset = start;
    for (index, line) in context.source[start..end].split_inclusive('\n').enumerate() {
        let line_end = offset + line.len();
        if index > 0
            && line.ends_with('\n')
            && line.trim().is_empty()
            && !context
                .comments
                .iter()
                .any(|comment| comment.range.start < line_end && comment.range.end > offset)
        {
            return true;
        }

        offset = line_end;
    }
    false
}

fn leading_comment(context: &Context<'_>, end: usize, start: usize) -> Option<usize> {
    context
        .comments
        .iter()
        .find(|comment| {
            comment.range.start >= end
                && comment.range.end <= start
                && context.source[end..comment.range.start].contains('\n')
        })
        .map(|comment| comment.range.start)
}

pub(crate) fn separating_edit(
    context: &Context<'_>,
    end: usize,
    start: usize,
) -> Option<(usize, usize, String)> {
    let boundary = leading_comment(context, end, start).unwrap_or(start);
    if has_blank_line(context, end, boundary) {
        return None;
    }

    let line_start = context.source[..boundary].rfind('\n').map_or(0, |p| p + 1);
    let newline = fix::newline(context.source, boundary);
    if line_start >= end
        && context.source[line_start..boundary]
            .chars()
            .all(char::is_whitespace)
    {
        Some((line_start, line_start, newline.to_owned()))
    } else {
        let prefix = &context.source[end..boundary];
        let start = end + prefix.trim_end_matches([' ', '\t']).len();
        Some((start, boundary, newline.repeat(2)))
    }
}

impl Check<'_> {
    fn pairs<T: Spanned>(&mut self, items: &[T], group: fn(&T) -> Option<Group>) {
        for pair in items.windows(2) {
            self.pair(&pair[0], &pair[1], group);
        }
    }

    fn pair<T: Spanned>(&mut self, previous: &T, current: &T, group: fn(&T) -> Option<Group>) {
        let current_span = current.span();
        let end = previous.span().byte_range().end;
        let start = current_span.byte_range().start;
        let grouped = group(previous).is_some() && group(previous) == group(current);
        if grouped && leading_comment(self.context, end, start).is_none() {
            return;
        }

        let Some((fix_start, fix_end, replacement)) = separating_edit(self.context, end, start)
        else {
            return;
        };
        self.findings.push(self.context.report(
            "require-readable-spacing", current_span, "missing blank line between declarations",
            "Insert a blank line before this declaration and its attached documentation, attributes, or leading comments.",
        ).with_fix(fix_start, fix_end, replacement));
    }
}

impl<'ast> Visit<'ast> for Check<'_> {
    fn visit_file(&mut self, file: &'ast File) {
        self.pairs(&file.items, item_group);
        visit::visit_file(self, file);
    }

    fn visit_item_mod(&mut self, module: &'ast ItemMod) {
        if let Some((_, items)) = &module.content {
            self.pairs(items, item_group);
        }

        visit::visit_item_mod(self, module);
    }

    fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
        self.pairs(&item.items, |item| match item {
            ImplItem::Const(item) => compact_group(item.span(), &item.attrs, Group::Constants),
            _ => None,
        });
        visit::visit_item_impl(self, item);
    }

    fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
        self.pairs(&item.items, |item| match item {
            TraitItem::Const(item) => compact_group(item.span(), &item.attrs, Group::Constants),
            _ => None,
        });
        visit::visit_item_trait(self, item);
    }

    fn visit_item_foreign_mod(&mut self, item: &'ast ItemForeignMod) {
        self.pairs(&item.items, |item| match item {
            ForeignItem::Static(item) => compact_group(item.span(), &item.attrs, Group::Constants),
            _ => None,
        });
        visit::visit_item_foreign_mod(self, item);
    }

    fn visit_block(&mut self, block: &'ast Block) {
        for pair in block.stmts.windows(2) {
            if let (Stmt::Item(previous), Stmt::Item(current)) = (&pair[0], &pair[1]) {
                self.pair(previous, current, item_group);
            }
        }

        visit::visit_block(self, block);
    }
}

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

pub(crate) fn check_fields(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
            if let Fields::Named(fields) = &item.fields {
                for (previous, current) in fields.named.iter().zip(fields.named.iter().skip(1)) {
                    let edit = separating_edit(
                        self.context,
                        previous.span().byte_range().end,
                        current.span().byte_range().start,
                    );
                    if let Some((start, end, replacement)) = edit {
                        self.findings.push(
                            self.context
                                .report(
                                    "require-field-spacing",
                                    current.span(),
                                    "missing blank line between struct fields",
                                    "Insert a blank line before this field and its attributes or leading comments; `cargo xtask no-slop --fix` does it.",
                                )
                                .with_fix(start, end, replacement),
                        );
                    }
                }
            }

            visit::visit_item_struct(self, item);
        }
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

fn item_group(item: &Item) -> Option<Group> {
    match item {
        Item::Use(item) => compact_group(item.span(), &item.attrs, Group::Imports),
        Item::ExternCrate(item) => compact_group(item.span(), &item.attrs, Group::Imports),
        Item::Mod(item) if item.content.is_none() => {
            compact_group(item.span(), &item.attrs, Group::Modules)
        }
        Item::Const(item) => compact_group(item.span(), &item.attrs, Group::Constants),
        Item::Static(item) => compact_group(item.span(), &item.attrs, Group::Constants),
        _ => None,
    }
}

fn compact_group(span: Span, attrs: &[Attribute], group: Group) -> Option<Group> {
    if attrs.iter().any(|attr| attr.path().is_ident("doc")) {
        return None;
    }

    if group == Group::Constants && span.start().line != span.end().line {
        return None;
    }
    Some(group)
}

#[cfg(test)]
mod tests {
    use super::check_fields;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_fields_without_a_blank_line_are_reported() {
        let code = r"
struct Record {
    id: u64, // the key
    // Text for people.
    name: String,

    state: State,
}
enum Reply { Found { id: u64, name: String } }
struct Pair(u64, u64);
";
        assert_eq!(findings(check_fields, code).len(), 1);
    }
}
