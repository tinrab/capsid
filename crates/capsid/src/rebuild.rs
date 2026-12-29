use std::{
    io::{self, Write},
    process::ExitCode,
};

use capsid_authority::Survivor;
use capsid_cluster::Succeeded;
use capsid_error::Result;
use capsid_model::time::UnixMillis;
use clap::Args;
use serde::Serialize;

use crate::{
    cli::StateDirArgs,
    output::{Output, elapsed},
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
        help = "Rebuild the cluster; without this, only show how far the state of this controller goes"
    )]
    yes: bool,
}

#[derive(Serialize)]
struct Rebuilt {
    #[serde(flatten)]
    survivor: Survivor,

    #[serde(skip_serializing_if = "Option::is_none")]
    succession: Option<Succeeded>,
}

impl Rebuilt {
    fn describe(&self, out: &mut impl Write) -> io::Result<()> {
        let Self {
            survivor,
            succession,
        } = self;
        let age = elapsed(survivor.active_at, UnixMillis::now());
        writeln!(
            out,
            "controller {}, last active {age} ago: term {}, last entry {}; it knew that the entries to {} were committed",
            survivor.member, survivor.term, survivor.last, survivor.applied
        )?;
        let Some(succession) = succession else {
            if survivor.replaced {
                writeln!(
                    out,
                    "\nThis controller stopped because its cluster was restored or rebuilt elsewhere. Rebuild from it only if that cluster is gone; otherwise join it again with `capsid node join-controller --replace`."
                )?;
            }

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
    let succession = args
        .yes
        .then(|| capsid_cluster::rebuild(root, args.succession.into()))
        .transpose()?;
    let rebuilt = Rebuilt {
        survivor,
        succession,
    };
    output.show(&rebuilt, |out| rebuilt.describe(out))?;
    Ok(ExitCode::SUCCESS)
}
