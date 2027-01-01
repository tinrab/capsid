// What a check found, and the files it leaves.

use std::{
    fs,
    io::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_check::{Report, Verdict};
use capsid_error::Result;
use serde::Serialize;
use tempfile::TempDir;

use crate::{exit, output::Output, sim::temporary};

// The directory of the histories and the steps.
pub(crate) struct Files {
    pub(crate) path: PathBuf,

    // Removed unless a run found something.
    temporary: Option<TempDir>,
}

// The runs of a check, one for each seed until one found something.
#[derive(Serialize)]
struct Checked<'r> {
    reports: &'r [Report],

    files: Option<&'r Path>,
}

impl Files {
    pub(crate) fn create(chosen: Option<&Path>) -> Result<Self> {
        if let Some(path) = chosen {
            fs::create_dir_all(path)?;
            return Ok(Self {
                path: path.to_owned(),
                temporary: None,
            });
        }

        let temporary = temporary("capsid-check-")?;
        Ok(Self {
            path: temporary.path().to_owned(),
            temporary: Some(temporary),
        })
    }

    // Shows the run that found something, or else the first that isn't a pass.
    pub(crate) fn show(self, reports: &[Report], output: Output) -> Result<ExitCode> {
        let shown = reports
            .iter()
            .find(|report| matches!(report.verdict, Verdict::Violation | Verdict::Stuck))
            .or_else(|| {
                reports
                    .iter()
                    .find(|report| report.verdict != Verdict::Pass)
            })
            .or_else(|| reports.last());
        let verdict = shown.map_or(Verdict::Pass, |report| report.verdict);
        let kept = match self.temporary {
            Some(temporary) if verdict == Verdict::Pass => {
                temporary.close()?;
                None
            }
            Some(temporary) => Some(temporary.keep()),
            None => Some(self.path),
        };
        let checked = Checked {
            reports,
            files: kept.as_deref(),
        };
        output.show(&checked, |out| {
            if let Some(report) = shown {
                write!(out, "{report}")?;
            }

            if let Some(kept) = &kept {
                writeln!(
                    out,
                    "\nThe histories and the steps are in {}.",
                    kept.display()
                )?;
            }
            Ok(())
        })?;
        Ok(match verdict {
            Verdict::Pass => ExitCode::SUCCESS,
            Verdict::Violation => exit::VIOLATION.into(),
            Verdict::Stuck => exit::STUCK.into(),
            Verdict::Inconclusive => exit::INCONCLUSIVE.into(),
        })
    }
}
