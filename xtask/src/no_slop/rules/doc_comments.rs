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

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_outer_and_inner_doc_comments_are_reported() {
        let code = "//! Crate.\n/// Item.\nfn run() {}\n/** Block. */\nfn stop() {}\n";
        assert_eq!(findings(check, code).len(), 3);
    }

    #[test]
    fn test_ordinary_comments_are_accepted() {
        let code = "// Why.\n//// Banner.\n/* Note. */\nfn run() {}\n";
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
