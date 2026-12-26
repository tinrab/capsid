use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
};

use capsid_error::{Error, Result};
use capsid_model::{Selector, dataset::MAX_VERSIONS, job::group::MAX_MEMBERS};
use capsid_protocol::MAX_ARGS;
use globset::GlobBuilder;

use crate::{
    batch::BatchArgs,
    tree::{self, Source},
};

const ITEM: &str = "{}";

const STEM: &str = "{stem}";

const INDEX: &str = "{index}";

const STANDARD_INPUT: &str = "-";

// A command before its items are filled in.
#[derive(Clone, Copy)]
pub(crate) struct Template<'a> {
    pub(crate) entrypoint: Option<&'a str>,

    pub(crate) argv: &'a [String],
}

// One job of a fanned-out run.
pub(crate) struct Job {
    pub(crate) index: usize,

    // The files or lines it was given, and none for a job of `--count`.
    pub(crate) items: Vec<String>,

    pub(crate) entrypoint: Option<String>,

    pub(crate) argv: Vec<String>,
}

impl Job {
    fn create(index: usize, items: Vec<String>, template: Template) -> Result<Self> {
        let entrypoint = template
            .entrypoint
            .map(|program| substitute(program, index, &items))
            .transpose()?;
        let mut argv = Vec::new();
        for argument in template.argv {
            match argument.as_str() {
                ITEM if !items.is_empty() => argv.extend(items.iter().cloned()),
                STEM if !items.is_empty() => argv.extend(items.iter().map(|item| stem(item))),
                _ => argv.push(substitute(argument, index, &items)?),
            }
        }

        if argv.len() > MAX_ARGS {
            return Err(Error::invalid(format!(
                "a run takes at most {MAX_ARGS} arguments, and --batch makes {}",
                argv.len()
            )));
        }
        Ok(Self {
            index,
            items,
            entrypoint,
            argv,
        })
    }

    pub(crate) fn name(&self, group: &Selector) -> String {
        format!("{group}-{}", self.index)
    }
}

// The jobs of a fanned-out run, or none for a single run.
pub(crate) fn jobs(
    args: &BatchArgs,
    source: &Source,
    template: Template,
) -> Result<Option<Vec<Job>>> {
    let items = if let Some(pattern) = &args.each {
        matching(source, pattern)?
    } else if let Some(file) = &args.each_line {
        lines(file)?
    } else if let Some(count) = args.count {
        let count = usize::try_from(count)
            .map_err(|error| Error::out_of_range("--count is too large").with_source(error))?;
        if count == 0 {
            return Err(Error::invalid("--count is at least 1"));
        }

        check_size(count, None, args.out.is_some())?;
        return (0..count)
            .map(|index| Job::create(index, Vec::new(), template))
            .collect::<Result<_>>()
            .map(Some);
    } else {
        return Ok(None);
    };

    let names_items = template
        .entrypoint
        .into_iter()
        .chain(template.argv.iter().map(String::as_str))
        .any(|argument| {
            [ITEM, STEM, INDEX]
                .iter()
                .any(|name| argument.contains(name))
        });
    if !names_items {
        return Err(Error::invalid(
            "every run would do the same; put {} where the command takes its file or line",
        ));
    }

    let batch = usize::from(args.batch.get());
    check_size(
        items.len().div_ceil(batch),
        Some(items.len()),
        args.out.is_some(),
    )?;
    items
        .chunks(batch)
        .enumerate()
        .map(|(index, items)| Job::create(index, items.to_vec(), template))
        .collect::<Result<_>>()
        .map(Some)
}

// Refuses more jobs than a group holds, or than the dataset of their outputs
// has versions; `items` is how many a larger batch could spread over fewer.
fn check_size(jobs: usize, items: Option<usize>, has_output: bool) -> Result<()> {
    let most = if has_output {
        MAX_MEMBERS.min(MAX_VERSIONS)
    } else {
        MAX_MEMBERS
    };
    let most = usize::try_from(most)
        .map_err(|error| Error::internal("the limit of a group").with_source(error))?;
    if jobs <= most {
        return Ok(());
    }

    let output = if has_output { " with --out" } else { "" };
    let hint = items.map_or_else(String::new, |items| {
        format!("; --batch {} fits", items.div_ceil(most))
    });
    Err(Error::invalid(format!(
        "a fanned-out run{output} has at most {most} jobs, and this one has {jobs}{hint}"
    )))
}

fn matching(source: &Source, pattern: &str) -> Result<Vec<String>> {
    let matcher = GlobBuilder::new(pattern)
        .literal_separator(true)
        .build()
        .map_err(|error| Error::invalid(format!("--each {pattern:?}")).with_source(error))?
        .compile_matcher();
    let files: Vec<String> = tree::files(&source.root, &source.selection)?
        .into_iter()
        .filter(|path| matcher.is_match(path))
        .collect();
    if files.is_empty() {
        return Err(Error::invalid(format!(
            "--each {pattern:?} matches no file that is uploaded"
        )));
    }
    Ok(files)
}

fn lines(file: &str) -> Result<Vec<String>> {
    let text = if file == STANDARD_INPUT {
        io::read_to_string(io::stdin())?
    } else {
        fs::read_to_string(PathBuf::from(file))
            .map_err(|error| Error::invalid(format!("--each-line {file}")).with_source(error))?
    };
    let lines = distinct(&text);
    if lines.is_empty() {
        return Err(Error::invalid(format!("--each-line {file} has no lines")));
    }
    Ok(lines)
}

// Two jobs for one item would write the same files.
fn distinct(text: &str) -> Vec<String> {
    let mut seen = BTreeSet::new();
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && seen.insert(*line))
        .map(str::to_owned)
        .collect()
}

fn stem(item: &str) -> String {
    Path::new(item)
        .file_stem()
        .map_or_else(String::new, |stem| stem.to_string_lossy().into_owned())
}

// The placeholders inside one argument, which has room for one item.
fn substitute(argument: &str, index: usize, items: &[String]) -> Result<String> {
    // An item may hold `{index}` itself, so it goes in last.
    let argument = argument.replace(INDEX, &index.to_string());
    if !argument.contains(ITEM) && !argument.contains(STEM) {
        return Ok(argument);
    }

    match items {
        [] => Ok(argument),
        [item] => Ok(argument.replace(STEM, &stem(item)).replace(ITEM, item)),
        _ => Err(Error::invalid(format!(
            "{argument:?} has room for one item; with --batch, the items need an argument that is exactly {{}}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn template(argv: &[String]) -> Template<'_> {
        Template {
            entrypoint: Some("tool"),
            argv,
        }
    }

    #[test]
    fn test_an_argument_of_its_own_takes_every_item() -> Result {
        let items = vec!["scenes/a.blend".to_owned(), "scenes/b.blend".to_owned()];
        let argv = ["{}", "--log", "{index}.log", "{stem}"].map(str::to_owned);
        let job = Job::create(3, items.clone(), template(&argv))?;
        assert_eq!(
            job.argv,
            [
                "scenes/a.blend",
                "scenes/b.blend",
                "--log",
                "3.log",
                "a",
                "b"
            ]
        );

        let argv = ["out/{stem}.png".to_owned()];
        assert!(Job::create(0, items.clone(), template(&argv)).is_err());
        let job = Job::create(0, items[..1].to_vec(), template(&argv))?;
        assert_eq!(job.argv, ["out/a.png"]);
        Ok(())
    }

    #[test]
    fn test_too_many_jobs_name_the_batch_that_fits() -> Result {
        assert!(check_size(2_048, Some(2_048), false).is_ok());
        let error = check_size(5_000, Some(5_000), true)
            .err()
            .ok_or("expected an error")?;
        assert!(error.to_string().contains("--batch 5 fits"), "{error}");
        Ok(())
    }
}
