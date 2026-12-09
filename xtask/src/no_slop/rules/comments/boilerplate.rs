use syn::File;

use super::{normalized, remove_comment, report_comments};
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(_file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    fn scaffolding(body: &str) -> bool {
        matches!(
            normalized(body).as_str(),
            "add your implementation here"
                | "replace with your actual implementation"
                | "replace this with your actual implementation"
                | "your code here"
                | "implementation goes here"
        )
    }

    fn boilerplate(body: &str) -> bool {
        scaffolding(body)
            || matches!(
                normalized(body).as_str(),
                "main logic"
                    | "core logic"
                    | "business logic"
                    | "helper function"
                    | "entry point"
                    | "error handling"
                    | "end if"
                    | "end loop"
                    | "end function"
            )
    }
    report_comments(
        context,
        "no-boilerplate-comments",
        boilerplate,
        "Remove empty labels, and replace scaffolding reminders with the intended behavior or a concrete remaining task.",
    )
    .into_iter()
    .map(|finding| {
        let body = context.source[finding.start.byte..finding.end.byte].trim_start_matches('/').trim();
        if scaffolding(body) { finding } else { remove_comment(context, finding) }
    })
    .collect()
}
