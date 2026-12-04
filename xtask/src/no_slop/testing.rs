use std::path::Path;

use syn::File;

use super::{context::Context, diagnostic::Diagnostic, source};

pub(crate) fn findings(
    check: fn(&File, &Context<'_>) -> Vec<Diagnostic>,
    code: &str,
) -> Vec<String> {
    findings_in(check, "src/sample.rs", code)
}

pub(crate) fn findings_in(
    check: fn(&File, &Context<'_>) -> Vec<Diagnostic>,
    path: &str,
    code: &str,
) -> Vec<String> {
    let prepared = source::prepare(code);
    let Ok(file) = syn::parse_file(&prepared) else {
        panic!("test source does not parse");
    };
    let context = Context::new(Path::new(path), code, &file, false);
    check(&file, &context)
        .into_iter()
        .map(|diagnostic| diagnostic.message)
        .collect()
}
