use syn::File;

use super::{normalized, report_comments};
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(_file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    fn vague(body: &str) -> bool {
        let body = normalized(body);
        let task = ["todo", "fixme"].into_iter().find_map(|marker| {
            let suffix = body.strip_prefix(marker)?;
            if !suffix.is_empty() && !suffix.starts_with(':') && !suffix.starts_with(' ') {
                return None;
            }

            let suffix = suffix.trim_start();
            Some(suffix.strip_prefix(':').unwrap_or(suffix).trim())
        });
        task.is_some_and(|task| {
            matches!(
                task,
                "" | "improve this"
                    | "fix this"
                    | "implement this"
                    | "add more validation"
                    | "optimize later"
            )
        })
    }
    report_comments(
        context,
        "no-vague-todos",
        vague,
        "Describe the specific remaining change; an issue link is optional.",
    )
}
