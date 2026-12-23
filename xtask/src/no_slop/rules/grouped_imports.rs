use std::collections::BTreeSet;

use syn::{File, ItemUse, UseTree, Visibility, spanned::Spanned};

use crate::no_slop::{
    context::Context,
    diagnostic::Diagnostic,
    fix,
    imports::{self, Import},
};

#[derive(Default)]
struct Node {
    name: String,

    aliases: Vec<(Option<String>, bool)>,

    children: Vec<Self>,
}

impl Node {
    fn insert(&mut self, path: &[String], alias: Option<String>, type_only: bool) {
        let Some((name, rest)) = path.split_first() else {
            self.aliases.push((alias, type_only));
            return;
        };
        let index = self
            .children
            .iter()
            .position(|node| &node.name == name)
            .unwrap_or_else(|| {
                self.children.push(Self {
                    name: name.clone(),
                    ..Self::default()
                });
                self.children.len() - 1
            });
        self.children[index].insert(rest, alias, type_only);
    }

    fn render(&self) -> Vec<String> {
        let named = |name: &str, alias: &Option<String>| {
            alias
                .as_ref()
                .map_or_else(|| name.to_owned(), |alias| format!("{name} as {alias}"))
        };
        if self.children.is_empty() {
            return self
                .aliases
                .iter()
                .map(|(alias, type_only)| {
                    named(
                        &format!("{}{}", self.name, if *type_only { "::self" } else { "" }),
                        alias,
                    )
                })
                .collect();
        }

        let mut children: Vec<_> = self.children.iter().flat_map(Self::render).collect();
        // Preserve explicit self imports: they bind only the type namespace.
        // Plain terminal imports must remain separate from their child paths.
        let mut separate = Vec::new();
        let self_count = self.aliases.iter().filter(|(_, is_self)| *is_self).count();
        for (alias, is_self) in &self.aliases {
            if *is_self && self_count == 1 {
                children.insert(0, named("self", alias));
            } else {
                let name = format!("{}{}", self.name, if *is_self { "::self" } else { "" });
                separate.push(named(&name, alias));
            }
        }

        let tail = if let [child] = children.as_slice() {
            child.clone()
        } else {
            format!("{{{}}}", children.join(", "))
        };
        separate.push(format!("{}::{tail}", self.name));
        separate
    }
}

struct Group {
    root: String,

    absolute: bool,

    visibility: Vec<String>,

    tree: Node,
}

fn category(root: &str) -> u8 {
    match root {
        "std" | "core" | "alloc" => 0,
        "crate" | "self" | "super" => 2,
        _ => 1,
    }
}

fn grouped(leaves: impl Iterator<Item = Import>) -> Vec<(u8, String)> {
    let mut groups: Vec<Group> = Vec::new();
    for leaf in leaves {
        let mut path = leaf.path;
        if leaf.glob {
            path.push("*".to_owned());
        }

        let root = path[0].clone();
        let index = groups
            .iter()
            .position(|group| {
                group.root == root
                    && group.absolute == leaf.absolute
                    && group.visibility == leaf.visibility
            })
            .unwrap_or_else(|| {
                groups.push(Group {
                    root: root.clone(),
                    absolute: leaf.absolute,
                    visibility: leaf.visibility,
                    tree: Node {
                        name: root,
                        ..Node::default()
                    },
                });
                groups.len() - 1
            });
        groups[index]
            .tree
            .insert(&path[1..], leaf.alias, leaf.type_only);
    }

    groups.sort_by_key(|group| category(&group.root));
    groups
        .into_iter()
        .map(|group| {
            let visibility = if group.visibility.is_empty() {
                String::new()
            } else {
                format!("{} ", group.visibility.join(" "))
            };
            let tree = group.tree.render();
            let tree = if tree.len() == 1 {
                tree[0].clone()
            } else {
                format!("{{{}}}", tree.join(", "))
            };
            (
                category(&group.root),
                format!(
                    "{visibility}use {}{tree};",
                    if group.absolute { "::" } else { "" }
                ),
            )
        })
        .collect()
}

fn shape(tree: &UseTree) -> String {
    match tree {
        UseTree::Path(path) => format!("{}::{}", path.ident, shape(&path.tree)),
        UseTree::Name(name) => name.ident.to_string(),
        UseTree::Rename(rename) => format!("{} as {}", rename.ident, rename.rename),
        UseTree::Glob(_) => "*".to_owned(),
        UseTree::Group(group) => {
            let mut items: Vec<_> = group.items.iter().map(shape).collect();
            items.sort();
            if let [item] = items.as_slice() {
                item.clone()
            } else {
                format!("{{{}}}", items.join(","))
            }
        }
    }
}

fn signature(item: &ItemUse, source: &str) -> (Vec<String>, bool, String) {
    (
        fix::tokens(&source[item.vis.span().byte_range()]),
        item.leading_colon.is_some(),
        shape(&item.tree),
    )
}

fn protected(item: &ItemUse, context: &Context<'_>) -> bool {
    let range = item.span().byte_range();
    context.comments.iter().any(|comment| {
        let before = comment.range.end <= range.start
            && context.source[comment.range.end..range.start]
                .trim()
                .is_empty()
            && !comment.text.starts_with("//!")
            && !comment.text.starts_with("/*!");
        let inside = comment.range.start < range.end && comment.range.end > range.start;
        let trailing = comment.range.start >= range.end
            && !context.source[range.end..comment.range.start].contains('\n')
            && context.source[range.end..comment.range.start]
                .trim()
                .is_empty();
        before || inside || trailing
    })
}

fn item_category(item: &ItemUse, context: &Context<'_>) -> Option<u8> {
    imports::flatten(item, context.source)
        .first()
        .map(|leaf| category(leaf.path.first().map_or("*", String::as_str)))
}

fn is_private(item: &ItemUse) -> bool {
    matches!(item.vis, Visibility::Inherited)
}

fn has_blank_line(context: &Context<'_>, previous: &ItemUse, current: &ItemUse) -> bool {
    context.source[previous.span().byte_range().end..current.span().byte_range().start]
        .split_inclusive('\n')
        .enumerate()
        .any(|(index, line)| index > 0 && line.ends_with('\n') && line.trim().is_empty())
}

// The private imports of a run that open a second group for their roots, where
// a re-export or a comment keeps the fix below from seeing both groups.
fn reopened<'a>(run: &[&'a ItemUse], context: &Context<'_>) -> Vec<&'a ItemUse> {
    let private: Vec<_> = run
        .iter()
        .copied()
        .filter(|item| is_private(item))
        .collect();
    let mut closed = BTreeSet::new();
    let mut found = Vec::new();
    for pair in private.windows(2) {
        if has_blank_line(context, pair[0], pair[1]) {
            closed.insert(item_category(pair[0], context));
            if closed.contains(&item_category(pair[1], context)) {
                found.push(pair[1]);
            }
        }
    }
    found
}

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    let mut findings: Vec<Diagnostic> = Vec::new();
    for run in imports::runs(file) {
        let reopened = reopened(&run, context);
        for run in run
            .split(|item| protected(item, context))
            .filter(|run| !run.is_empty())
        {
            let groups = grouped(
                run.iter()
                    .flat_map(|item| imports::flatten(item, context.source)),
            );

            let range = imports::range(run);
            let newline = fix::newline(context.source, range.start);
            let line_start = context.source[..range.start]
                .rfind('\n')
                .map_or(0, |i| i + 1);
            let indent: String = context.source[line_start..range.start]
                .chars()
                .take_while(|c| *c == ' ' || *c == '\t')
                .collect();

            let mut replacement = String::new();
            let mut previous = None;
            for (category, text) in groups {
                if let Some(previous) = previous {
                    replacement.push_str(newline);
                    if previous != category {
                        replacement.push_str(newline);
                    }

                    replacement.push_str(&indent);
                }

                replacement.push_str(&text);
                previous = Some(category);
            }

            // A rendering that does not parse matches nothing, so the run is reported and fix validation rejects the edit.
            let expected: Vec<_> = syn::parse_file(&replacement).map_or_default(|parsed| {
                parsed
                    .items
                    .iter()
                    .filter_map(|item| {
                        if let syn::Item::Use(item) = item {
                            Some(signature(item, &replacement))
                        } else {
                            None
                        }
                    })
                    .collect()
            });
            let actual: Vec<_> = run
                .iter()
                .map(|item| signature(item, context.source))
                .collect();
            let separated = run.windows(2).all(|pair| {
                let apart = has_blank_line(context, pair[0], pair[1]);
                if item_category(pair[0], context) == item_category(pair[1], context) {
                    !apart || !is_private(pair[0]) || !is_private(pair[1])
                } else {
                    apart
                }
            });
            if actual != expected || !separated {
                findings.push(context.report_range("require-grouped-imports", range.clone(), "group imports by written root and separate standard, external, and local roots", "Merge shared import prefixes using braces and separate root categories with a blank line.").with_fix(range.start, range.end, replacement));
            }
        }

        for item in reopened {
            let start = item.span().byte_range().start;
            let reported = findings
                .iter()
                .any(|finding| (finding.start.byte..finding.end.byte).contains(&start));
            if !reported {
                findings.push(context.report(
                    "require-grouped-imports",
                    item.span(),
                    "a second group of imports for the same kind of root",
                    "Move this import into the first group; name a child module's item from `crate::`.",
                ));
            }
        }
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_a_second_group_of_the_same_roots_is_reported() {
        let split = "use std::fs;\n\nuse serde::Serialize;\n\nuse syn::File;\n";
        let around_a_re_export =
            "use serde::Serialize;\n\npub use error::Error;\n\nuse token::Token;\n";
        let after_a_comment = "use crate::a::A;\n\n// Kept apart.\nuse crate::b::B;\n";
        for code in [split, around_a_re_export, after_a_comment] {
            assert_eq!(findings(check, code).len(), 1, "{code}");
        }
    }

    #[test]
    fn test_one_group_for_each_kind_of_root_is_accepted() {
        let code = r"
use std::fs;

use serde::Serialize;

pub use uuid;

pub use error::Error;

use crate::token::Token;
";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
