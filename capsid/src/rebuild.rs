use std::{
    io::{self, Write},
    process::ExitCode,
};

use capsid_cluster::Succeeded;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::time::UnixMillis;
use clap::Args;
use serde::Serialize;

use crate::{
    cli::StateDirArgs,
    output::{Output, span},
    snapshot::{SuccessionArgs, describe_succession},
};

#[derive(Args)]
pub(crate) struct RebuildArgs {
    #[command(flatten)]
    state: StateDirArgs,

    #[command(flatten)]
    succession: SuccessionArgs,

    #[arg(
        long,
        help = "Do it; without this the command only says how far the state here goes"
    )]
    yes: bool,
}

#[derive(Serialize)]
struct Rebuilt {
    done: bool,

    member: u64,

    // Of the last entry in the log, which decides between two survivors.
    term: u64,

    last: u64,

    // The last entry that this controller knew to be committed.
    applied: u64,

    written_at: UnixMillis,

    #[serde(skip_serializing_if = "Option::is_none")]
    succession: Option<Succeeded>,
}

impl Rebuilt {
    fn describe(&self, out: &mut impl Write) -> io::Result<()> {
        let age = span(millis(UnixMillis::now().duration_since(self.written_at)));
        writeln!(
            out,
            "controller {}: term {}, last entry {}, written {age} ago; it knew that the entries to {} were committed",
            self.member, self.term, self.last, self.applied
        )?;
        let Some(succession) = &self.succession else {
            return writeln!(
                out,
                "\nNothing changed. If more than one controller is left, rebuild from the one with the highest term, and of those the last entry, and join the others to it. Then run this again with --yes."
            );
        };
        describe_succession(out, succession)
    }
}

pub(crate) fn run(args: RebuildArgs, output: Output) -> Result<ExitCode> {
    let root = &args.state.state_dir;
    let survivor = capsid_cluster::survivor(root)?;
    let succession = if args.yes {
        Some(capsid_cluster::rebuild(
            root,
            args.succession.options(true),
        )?)
    } else {
        None
    };
    let rebuilt = Rebuilt {
        done: succession.is_some(),
        member: survivor.member,
        term: survivor.term,
        last: survivor.last,
        applied: survivor.applied,
        written_at: survivor.written_at,
        succession,
    };
    output.show(&rebuilt, |out| rebuilt.describe(out))?;
    Ok(ExitCode::SUCCESS)
}
