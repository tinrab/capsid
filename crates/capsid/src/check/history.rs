use std::{
    fs::File,
    io::{self, BufReader, Write as _},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_error::Result;
use capsid_history::{History, Model, Verdict};
use clap::{
    Args,
    builder::{PossibleValuesParser, TypedValueParser},
};

use crate::{exit, output::Output};

const STANDARD_INPUT: &str = "-";

#[derive(Args)]
pub(crate) struct HistoryArgs {
    #[arg(help = "The history, one JSON object on each line; `-` is standard input")]
    file: PathBuf,

    #[arg(
        long,
        value_parser = PossibleValuesParser::new(Model::ALL.iter().map(|model| model.as_str()))
            .try_map(|name| name.parse::<Model>()),
        default_value = Model::Kv.as_str(),
        help = "`kv` if a key holds a value or a list, `set` if it holds elements without an order"
    )]
    model: Model,
}

pub(crate) fn run(args: &HistoryArgs, output: Output) -> Result<ExitCode> {
    let history = if args.file == Path::new(STANDARD_INPUT) {
        History::read(io::stdin().lock())
    } else {
        History::read(BufReader::new(File::open(&args.file)?))
    }?;
    let report = capsid_history::check(&history, args.model);
    output.show(&report, |out| write!(out, "{report}"))?;
    Ok(match report.verdict {
        Verdict::Pass => ExitCode::SUCCESS,
        Verdict::Violation => exit::VIOLATION.into(),
        Verdict::Inconclusive => exit::INCONCLUSIVE.into(),
    })
}
