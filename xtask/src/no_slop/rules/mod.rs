mod comments;
mod derive_order;
mod discarded_errors;
mod doc_comments;
mod duplicate_context;
mod duration_kinds;
mod duration_literals;
mod eager_context;
mod error_display;
mod error_messages;
mod error_sources;
mod error_support;
mod fallible_constructors;
mod grouped_imports;
mod inline_crate_paths;
mod inline_sql;
mod library_printing;
mod lint_suppressions;
mod literal_io_errors;
mod literal_routes;
mod log_and_return;
mod long_inline_tests;
mod mods_before_imports;
mod module_layout;
mod named_enums;
mod path_attributes;
mod poison_propagation;
mod printed_errors;
mod readable_spacing;
mod runtime_builders;
mod saturating_conversions;
mod serde_support;
mod shared_helper_copies;
mod statement_spacing;
mod store_results;
mod string_errors;
mod stringified_errors;
mod super_paths;
mod test_names;
mod test_prefix;
mod tests_module_last;
mod unchecked_exists;
mod unit_literal_math;
mod unknown_fields;
mod vague_errors;
mod vague_module_names;
mod vague_type_names;
mod visibility;

pub(crate) use error_messages::without_trailing_punctuation;
use serde::Serialize;
use syn::{File, Item, Path};

use super::{context::Context, diagnostic::Diagnostic};

#[derive(Serialize)]
pub(crate) struct Rule {
    pub id: &'static str,

    pub description: &'static str,

    pub fixable: bool,

    #[serde(skip)]
    pub check: fn(&File, &Context<'_>) -> Vec<Diagnostic>,
}

pub(crate) const RULES: &[Rule] = &[
    Rule {
        id: "require-derive-order",
        fixable: false,
        description: "Order derives as Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, then the rest.",
        check: derive_order::check,
    },
    Rule {
        id: "require-store-result",
        fixable: false,
        description: "Write capsid_database::Result<T> instead of Result<T, StoreError>.",
        check: store_results::check,
    },
    Rule {
        id: "no-library-printing",
        fixable: false,
        description: "Keep println! and eprintln! out of library crates; report through capsid_core::diagnostic.",
        check: library_printing::check,
    },
    Rule {
        id: "no-poison-propagation",
        fixable: false,
        description: "Continue with a poisoned lock's value through the shared lock helpers instead of failing.",
        check: poison_propagation::check,
    },
    Rule {
        id: "no-literal-routes",
        fixable: false,
        description: "Write API paths only in capsid_model::api::route.",
        check: literal_routes::check,
    },
    Rule {
        id: "require-mods-before-imports",
        fixable: false,
        description: "Declare a module's children with `mod` before its imports.",
        check: mods_before_imports::check,
    },
    Rule {
        id: "require-tests-module-last",
        fixable: false,
        description: "Keep `mod tests` after the module's other items.",
        check: tests_module_last::check,
    },
    Rule {
        id: "no-vague-error-messages",
        fixable: false,
        description: "Replace exact generic error messages with operation-specific explanations.",
        check: vague_errors::check,
    },
    Rule {
        id: "no-duplicate-error-context",
        fixable: false,
        description: "Avoid adjacent literal error contexts that repeat the same message.",
        check: duplicate_context::check,
    },
    Rule {
        id: "require-error-sources",
        fixable: false,
        description: "Declare a source when a thiserror wrapper retains a recognized standard error.",
        check: error_sources::check,
    },
    Rule {
        id: "no-vague-test-names",
        fixable: false,
        description: "Replace placeholder and numeric-only test names with descriptions of behavior.",
        check: test_names::check,
    },
    Rule {
        id: "require-lowercase-error-messages",
        fixable: true,
        description: "Begin literal messages at conventional error APIs with lowercase prose and omit trailing punctuation.",
        check: error_messages::check,
    },
    Rule {
        id: "require-create-for-fallible-constructors",
        fixable: false,
        description: "Name fallible associated constructors create or create_* instead of new.",
        check: fallible_constructors::check,
    },
    Rule {
        id: "require-grouped-imports",
        fixable: true,
        description: "Group imports by written root and separate standard, external, and local roots.",
        check: grouped_imports::check,
    },
    Rule {
        id: "require-test-prefix",
        fixable: false,
        description: "Name test-attributed functions with the test_ prefix; ordinary helpers are exempt.",
        check: test_prefix::check,
    },
    Rule {
        id: "require-readable-spacing",
        fixable: true,
        description: "Separate sibling declarations with blank lines while preserving compact imports, modules, and constants.",
        check: readable_spacing::check,
    },
    Rule {
        id: "no-string-errors",
        fixable: false,
        description: "Use meaningful error types instead of Result errors of String, &str, or Box<dyn Error>.",
        check: string_errors::check,
    },
    Rule {
        id: "no-blanket-lint-suppression",
        fixable: false,
        description: "Avoid suppressing warnings or clippy::all as a group.",
        check: lint_suppressions::check_blanket,
    },
    Rule {
        id: "no-vague-type-names",
        fixable: false,
        description: "Name responsibilities rather than Manager, Helper, Processor, or Data types.",
        check: vague_type_names::check,
    },
    Rule {
        id: "no-decorative-comments",
        fixable: true,
        description: "Replace decorative comment separators and framed headings with ordinary explanations.",
        check: comments::decorative::check,
    },
    Rule {
        id: "no-boilerplate-comments",
        fixable: true,
        description: "Remove exact boilerplate labels that add no explanation.",
        check: comments::boilerplate::check,
    },
    Rule {
        id: "no-vague-todos",
        fixable: false,
        description: "Replace empty TODO/FIXME comments and generic placeholders with concrete tasks.",
        check: comments::todos::check,
    },
    Rule {
        id: "no-stringified-error-mapping",
        fixable: false,
        description: "Preserve the original error instead of directly mapping it to its display string.",
        check: stringified_errors::check,
    },
    Rule {
        id: "no-restricted-visibility",
        fixable: false,
        description: "Use private, pub(crate), or pub visibility instead of pub(super), pub(self), or pub(in path).",
        check: visibility::check,
    },
    Rule {
        id: "require-mod-rs-layout",
        fixable: false,
        description: "Put a module with child modules in name/mod.rs instead of a sibling name.rs file.",
        check: module_layout::check,
    },
    Rule {
        id: "no-doc-comments",
        fixable: false,
        description: "Do not write `///` or `//!` doc comments.",
        check: doc_comments::check,
    },
    Rule {
        id: "no-source-in-error-display",
        fixable: false,
        description: "Keep a thiserror source out of its message so error chains print the cause once.",
        check: error_display::check,
    },
    Rule {
        id: "no-log-and-return",
        fixable: false,
        description: "Log a failure where it is handled instead of logging it and then returning it.",
        check: log_and_return::check,
    },
    Rule {
        id: "no-eager-error-context",
        fixable: true,
        description: "Use with_context or wrap_err_with instead of formatting a context message eagerly.",
        check: eager_context::check,
    },
    Rule {
        id: "no-vague-module-names",
        fixable: false,
        description: "Name modules for a responsibility rather than utils, helpers, common, or misc.",
        check: vague_module_names::check,
    },
    Rule {
        id: "require-blank-after-block",
        fixable: true,
        description: "Separate a multi-line block from the next statement unless that statement returns the final value.",
        check: statement_spacing::check_block_endings,
    },
    Rule {
        id: "no-path-attributes",
        fixable: false,
        description: "Load modules from their conventional files instead of `#[path]` attributes.",
        check: path_attributes::check,
    },
    Rule {
        id: "no-super-super-paths",
        fixable: false,
        description: "Name items from `crate::` instead of writing `super::super::`.",
        check: super_paths::check,
    },
    Rule {
        id: "no-literal-io-errors",
        fixable: false,
        description: "Return a typed error instead of `io::Error::other` or `io::Error::new` with a written message.",
        check: literal_io_errors::check,
    },
    Rule {
        id: "no-inline-duration-literals",
        fixable: false,
        description: "Name literal durations as `Duration` constants instead of writing them in function bodies.",
        check: duration_literals::check,
    },
    Rule {
        id: "no-inline-crate-paths",
        fixable: false,
        description: "Import items instead of writing `crate::a::b` paths inside function bodies.",
        check: inline_crate_paths::check,
    },
    Rule {
        id: "no-saturating-try-from",
        fixable: false,
        description: "Return the out-of-range error of a checked conversion instead of replacing a failed `try_from` with `MAX` or `MIN`.",
        check: saturating_conversions::check,
    },
    Rule {
        id: "no-shared-helper-copies",
        fixable: false,
        description: "Use capsid-core's `lock`, `IgnoreNotFound`, `is_default`, test `Result`, and unit constants instead of defining copies.",
        check: shared_helper_copies::check,
    },
    Rule {
        id: "no-runtime-builder",
        fixable: false,
        description: "Build Tokio runtimes only in entry points and the daemon's `runtime` helper.",
        check: runtime_builders::check,
    },
    Rule {
        id: "no-unit-literal-math",
        fixable: false,
        description: "Scale units by named constants instead of a written 1000 or 1024, or a power of either.",
        check: unit_literal_math::check,
    },
    Rule {
        id: "no-discarded-error",
        fixable: false,
        description: "Keep the original error as a source instead of discarding it with `map_err(|_| ..)`.",
        check: discarded_errors::check,
    },
    Rule {
        id: "no-unnamed-duration-kind",
        fixable: false,
        description: "End the name of a `Duration` constant in its kind: timeout, interval, delay, grace, TTL, or margin.",
        check: duration_kinds::check,
    },
    Rule {
        id: "no-printed-error",
        fixable: false,
        description: "Attach an error as a source instead of printing it into another message, and turn it into text with `report()`.",
        check: printed_errors::check,
    },
    Rule {
        id: "require-deny-unknown-fields",
        fixable: false,
        description: "Refuse unknown fields in every type that Capsid deserializes.",
        check: unknown_fields::check,
    },
    Rule {
        id: "require-named-enum",
        fixable: false,
        description: "Declare a serialized enum of unit variants with `named_enum!`.",
        check: named_enums::check,
    },
    Rule {
        id: "no-inline-sql",
        fixable: false,
        description: "Name SQL statements as constants instead of writing them where they run.",
        check: inline_sql::check,
    },
    Rule {
        id: "no-unchecked-exists",
        fixable: false,
        description: "Ask for a file with `try_exists()?` instead of `exists()`, which hides errors.",
        check: unchecked_exists::check,
    },
    Rule {
        id: "no-long-inline-tests",
        fixable: false,
        description: "Move an inline test module over 120 lines to `name/tests.rs`.",
        check: long_inline_tests::check,
    },
    Rule {
        id: "require-field-spacing",
        fixable: true,
        description: "Separate the fields of a struct with blank lines.",
        check: readable_spacing::check_fields,
    },
];

pub(crate) fn is_known(id: &str) -> bool {
    RULES.iter().any(|rule| rule.id == id)
}

pub(crate) fn path_name(path: &Path) -> String {
    path.segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect::<Vec<_>>()
        .join("::")
}

// Calls `inspect` with the items of the file and of each inline module.
pub(crate) fn visit_modules<'ast>(items: &'ast [Item], inspect: &mut impl FnMut(&'ast [Item])) {
    inspect(items);
    for item in items {
        if let Item::Mod(module) = item
            && let Some((_, items)) = &module.content
        {
            visit_modules(items, inspect);
        }
    }
}
