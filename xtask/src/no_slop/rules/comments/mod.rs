pub(crate) mod boilerplate;
pub(crate) mod decorative;
pub(crate) mod todos;

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

fn remove_comment(context: &Context<'_>, finding: Diagnostic) -> Diagnostic {
    let source = context.source;
    let start = finding.start.byte;
    let end = finding.end.byte;

    let line_start = source[..start].rfind('\n').map_or(0, |p| p + 1);
    let line_end = source[end..]
        .find('\n')
        .map_or(source.len(), |p| end + p + 1);
    if source[line_start..start].chars().all(char::is_whitespace) {
        finding.with_fix(line_start, line_end, "")
    } else {
        let start = line_start
            + source[line_start..start]
                .trim_end_matches([' ', '\t'])
                .len();
        let end = if source[..line_end].ends_with("\r\n") {
            line_end - 2
        } else if source[..line_end].ends_with('\n') {
            line_end - 1
        } else {
            line_end
        };
        finding.with_fix(start, end, "")
    }
}

fn report_comments(
    context: &Context<'_>,
    id: &'static str,
    matches: fn(&str) -> bool,
    help: &'static str,
) -> Vec<Diagnostic> {
    context
        .comments
        .iter()
        .filter(|comment| {
            comment.ordinary_line
                && !context
                    .opaque_macros
                    .iter()
                    .any(|range| range.contains(&comment.range.start))
        })
        .filter_map(|comment| {
            let body = comment.text.trim_start_matches('/').trim();
            if body.starts_with("no-slop-allow") || !matches(body) {
                return None;
            }
            Some(context.report_range(
                id,
                comment.range.start..comment.range.start + comment.text.trim_end().len(),
                "comment adds no concrete explanation",
                help,
            ))
        })
        .collect()
}

fn normalized(body: &str) -> String {
    body.trim_end_matches(|c: char| c.is_ascii_punctuation() || c.is_whitespace())
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}
