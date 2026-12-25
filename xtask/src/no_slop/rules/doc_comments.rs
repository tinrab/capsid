use syn::File;

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

const HELP: &str = "Delete the doc comment; names and types carry the contract, and an inline `//` comment explains a non-obvious why.";

pub(crate) fn check(_file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    context
        .comments
        .iter()
        .filter(|comment| doc_comment(comment.text))
        .map(|comment| {
            context.report_range(
                "no-doc-comments",
                comment.range.clone(),
                "doc comments go stale as the code changes",
                HELP,
            )
        })
        .collect()
}

fn doc_comment(text: &str) -> bool {
    text.starts_with("//!")
        || (text.starts_with("///") && !text.starts_with("////"))
        || text.starts_with("/*!")
        || (text.starts_with("/**") && !text.starts_with("/***") && text != "/**/")
}
