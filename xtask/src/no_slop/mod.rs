pub(crate) mod cli;
pub(crate) mod config;
pub(crate) mod context;
pub(crate) mod diagnostic;
mod discovery;
pub(crate) mod fix;
mod imports;
pub(crate) mod rules;
mod source;
mod suppression;
mod test_scope;
#[cfg(test)]
mod testing;

use std::{
    fs,
    path::{Path, PathBuf},
};

use anyhow::Result;
pub(crate) use cli::run;
use context::Context;
use diagnostic::{Failure, FileChange, Level, Report};
use syn::{self, File};

use self::{
    cli::{FixMode, Options},
    config::Config,
    rules::RULES,
};

struct ParsedFile {
    path: PathBuf,

    source: String,

    syntax: File,

    is_test: bool,

    is_crate_root: bool,
}

impl ParsedFile {
    fn check(&self, path: &Path, source: &str, syntax: &File, config: &Config) -> Report {
        let mut context = Context::new(path, source, syntax, self.is_test);
        context.crate_root = self.is_crate_root;
        let mut report = Report::default();
        check_file(&context, syntax, config, &mut report);
        report
    }
}

pub(crate) fn scan(options: &Options) -> Result<Report> {
    let workspace = discovery::discover(options)?;
    let mut report = workspace.report;
    let mut parsed = Vec::new();
    for file in workspace.files {
        let path = file
            .path
            .strip_prefix(&workspace.root)
            .unwrap_or(&file.path);
        let source = match fs::read_to_string(&file.path) {
            Ok(source) => source,
            Err(error) => {
                report.failures.push(Failure::new(path, error));
                continue;
            }
        };
        if let Some(syntax) = parse_source(path, &source, &mut report) {
            parsed.push(ParsedFile {
                path: file.path,
                source,
                syntax,
                is_test: file.is_test,
                is_crate_root: file.is_crate_root,
            });
        }
    }

    test_scope::propagate(&mut parsed);
    for file in parsed {
        let path = file
            .path
            .strip_prefix(&workspace.root)
            .unwrap_or(&file.path);
        let mut local = file.check(path, &file.source, &file.syntax, &workspace.config);
        if options.fix_mode.enabled() && local.failures.is_empty() {
            match fix_file(&file, path, &workspace.config, &options.fix_mode) {
                Ok(Some(fixed)) => {
                    report.changes.push(fixed.change);
                    if let Some(remaining) = fixed.remaining {
                        report.summary.files_changed += 1;
                        local = remaining;
                    } else {
                        report.summary.files_would_change += 1;
                    }
                }
                Ok(None) => {}
                Err(error) => local
                    .failures
                    .push(Failure::new(path, error.context("could not fix file"))),
            }
        }

        report.summary.suppressed += local.summary.suppressed;
        report.diagnostics.extend(local.diagnostics);
        report.failures.extend(local.failures);
    }

    report.sort();
    Ok(report)
}

struct Fixed {
    change: FileChange,

    // What the rules still find, once the fixes are written.
    remaining: Option<Report>,
}

fn fix_file(
    file: &ParsedFile,
    path: &Path,
    config: &Config,
    mode: &FixMode,
) -> Result<Option<Fixed>> {
    let candidate = fix::plan(path, &file.source, file.is_test, config)?;
    if candidate == file.source {
        return Ok(None);
    }

    let syntax = syn::parse_file(&source::prepare(&candidate))?;
    let remaining = if mode.applies() {
        fix::commit(&file.path, &file.source, &candidate)?;
        Some(file.check(path, &candidate, &syntax, config))
    } else {
        None
    };
    let diff = similar::TextDiff::from_lines(file.source.as_str(), candidate.as_str())
        .unified_diff()
        .header(
            &format!("a/{}", path.display()),
            &format!("b/{}", path.display()),
        )
        .to_string();
    Ok(Some(Fixed {
        change: FileChange {
            path: path.to_owned(),
            diff,
            applied: mode.applies(),
        },
        remaining,
    }))
}

pub(crate) fn parse_source(path: &Path, source: &str, report: &mut Report) -> Option<File> {
    let prepared = source::prepare(source);
    let comments = source::comments(&prepared);
    if source::is_generated(&prepared, &comments) {
        report.summary.skipped += 1;
        return None;
    }

    let file = match syn::parse_file(&prepared) {
        Ok(file) => file,
        Err(error) => {
            // Even a failed parse provides an address into the original source.
            let empty = File {
                shebang: None,
                frontmatter: None,
                attrs: Vec::new(),
                items: Vec::new(),
            };
            let context = Context::new(path, source, &empty, false);
            let position = context.position(error.span().byte_range().start);
            report.failures.push(Failure {
                position: Some(position),
                ..Failure::new(path, error)
            });
            return None;
        }
    };
    report.summary.scanned += 1;
    Some(file)
}

pub(crate) fn check_file(context: &Context<'_>, file: &File, config: &Config, report: &mut Report) {
    let comments = &context.comments;
    let mut diagnostics = Vec::new();
    for rule in RULES {
        let level = config.level(rule.id);
        if level == Level::Off {
            continue;
        }

        diagnostics.extend(
            (rule.check)(file, context)
                .into_iter()
                .map(|mut diagnostic| {
                    diagnostic.level = level;
                    diagnostic
                }),
        );
    }

    let (suppressed, failures) = suppression::apply(context, comments, &mut diagnostics);
    report.summary.suppressed += suppressed;
    report.diagnostics.extend(diagnostics);
    report.failures.extend(failures);
}
