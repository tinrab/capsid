use syn::File;

use super::{remove_comment, report_comments};
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(_file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    fn decorative(body: &str) -> bool {
        ['=', '-', '*'].into_iter().any(|delimiter| {
            let leading = body.chars().take_while(|&c| c == delimiter).count();
            if leading == body.len() {
                return leading >= 8;
            }

            let trailing = body.chars().rev().take_while(|&c| c == delimiter).count();
            leading >= 4 && trailing >= 4 && !body[leading..body.len() - trailing].trim().is_empty()
        })
    }
    let mut findings = report_comments(
        context,
        "no-decorative-comments",
        decorative,
        "Use a plain explanation instead of a separator or framed heading.",
    );
    findings.retain(|finding| {
        context.source[..finding.start.byte]
            .rsplit('\n')
            .next()
            .is_some_and(|prefix| prefix.chars().all(char::is_whitespace))
    });
    findings
        .into_iter()
        .map(|finding| {
            let body = context.source[finding.start.byte..finding.end.byte]
                .trim_start_matches('/')
                .trim();
            let delimiter = body.chars().next().unwrap_or_default();
            let heading = body.trim_matches(delimiter).trim();
            if heading.is_empty() {
                remove_comment(context, finding)
            } else if heading.starts_with("no-slop-allow") {
                // Unframing this text would create a directive that did not exist.
                finding
            } else {
                let (start, end) = (finding.start.byte, finding.end.byte);
                finding.with_fix(start, end, format!("// {heading}"))
            }
        })
        .collect()
}
