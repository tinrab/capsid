use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write as _,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::ErrorReport as _;
use capsid_error::{Error, Result};
use capsid_model::{
    InstanceId, Selector,
    access::Principal,
    api::route,
    dataset::{Entry, Inspection, Version},
};
use capsid_protocol::ContentDigest;
use serde::Serialize;
use tokio::{
    signal::unix::{SignalKind, signal},
    time,
};

use crate::{batch::follow::POLL_INTERVAL, dataset, exit::INTERRUPTED, output::Output};

// How long a finished run's output may take to be published.
const OUTPUT_TIMEOUT: Duration = Duration::from_mins(2);

// How many of the paths that two runs wrote an error names.
const NAMED_CONFLICTS: usize = 16;

#[derive(Serialize)]
struct Downloaded {
    directory: String,

    runs: usize,

    files: u64,
}

// Downloads outputs into one directory, and remembers what each path held so
// that two runs that wrote one path differently are reported.
pub(crate) struct Downloader<'a> {
    client: &'a Client,

    outputs: &'a Selector,

    directory: PathBuf,

    written: BTreeMap<String, ContentDigest>,

    conflicts: BTreeSet<String>,

    versions: BTreeSet<u32>,

    // The instances whose versions were taken.
    writers: BTreeSet<InstanceId>,

    files: u64,
}

impl<'a> Downloader<'a> {
    pub(crate) fn new(client: &'a Client, outputs: &'a Selector, directory: PathBuf) -> Self {
        Self {
            client,
            outputs,
            directory,
            written: BTreeMap::new(),
            conflicts: BTreeSet::new(),
            versions: BTreeSet::new(),
            writers: BTreeSet::new(),
            files: 0,
        }
    }

    // Takes the versions that `instances` wrote and that it has not taken yet.
    pub(crate) async fn take_written(&mut self, instances: &BTreeSet<InstanceId>) -> Result<()> {
        let found: Inspection = self.client.get(&route::dataset(self.outputs)).await?;
        for version in found.versions {
            let Some(instance) = writer(&version).filter(|instance| instances.contains(instance))
            else {
                continue;
            };
            if self.versions.contains(&version.number) {
                continue;
            }

            self.take(&version).await?;
            self.writers.insert(instance);
        }
        Ok(())
    }

    // Takes what `instances` write until each has written a version; a run's
    // output is published a little after it ends.
    async fn wait_for(&mut self, instances: &BTreeSet<InstanceId>) -> Result<()> {
        // no-slop-allow: no-discarded-error -- an elapsed timeout carries nothing but its timeout
        time::timeout(OUTPUT_TIMEOUT, async {
            loop {
                self.take_written(instances).await?;
                if instances.is_subset(&self.writers) {
                    return Ok::<_, Error>(());
                }

                time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .map_err(|_| {
            Error::timed_out(
                "the output of a finished run is not there; it was downloaded before, or not published",
            )
        })??;
        Ok(())
    }

    async fn take(&mut self, version: &Version) -> Result<()> {
        let manifest = dataset::manifest(self.client, self.outputs, version.number).await?;
        for (path, entry) in &manifest.entries {
            if let Entry::File { digest, .. } = entry {
                match self.written.get(path) {
                    Some(earlier) if earlier != digest => {
                        self.conflicts.insert(path.clone());
                    }
                    Some(_) => {}
                    None => {
                        self.written.insert(path.clone(), digest.clone());
                    }
                }
            }
        }

        let got = dataset::get(
            self.client,
            self.outputs,
            &self.directory,
            Some(version.number),
            false,
        )
        .await?;
        self.files += got.fetched + got.kept;
        self.versions.insert(version.number);
        Ok(())
    }

    // Waits for what `instances` wrote, says what arrived, and removes it from
    // the dataset, which only carries the files here. After a conflict it keeps
    // them, since the directory has only one of the copies. An interrupt ends
    // the download and leaves the dataset as it is.
    pub(crate) async fn finish(
        mut self,
        instances: &BTreeSet<InstanceId>,
        output: Output,
    ) -> Result<ExitCode> {
        let mut interrupts = signal(SignalKind::interrupt())?;
        tokio::select! {
            waited = self.wait_for(instances) => waited?,
            _ = interrupts.recv() => return Ok(ExitCode::from(INTERRUPTED)),
        }

        let downloaded = Downloaded {
            directory: self.directory.display().to_string(),
            runs: self.versions.len(),
            files: self.files,
        };
        output.show(&downloaded, |out| {
            writeln!(
                out,
                "{} files from {} runs in {}",
                downloaded.files, downloaded.runs, downloaded.directory
            )
        })?;
        if !self.conflicts.is_empty() {
            let named: Vec<&str> = self
                .conflicts
                .iter()
                .map(String::as_str)
                .take(NAMED_CONFLICTS)
                .collect();
            return Err(Error::conflict(format!(
                "{} files were written by two runs with different contents, such as {}; the last run's copy is in {}, and every copy is in the dataset {}",
                self.conflicts.len(),
                named.join(", "),
                downloaded.directory,
                self.outputs
            )));
        }

        for version in &self.versions {
            let removed = dataset::remove_version(self.client, self.outputs, *version).await;
            if let Err(error) = removed {
                output.progress(format_args!(
                    "{}:{version} stays, although its files are here: {}",
                    self.outputs,
                    error.report()
                ));
            }
        }
        Ok(ExitCode::SUCCESS)
    }
}

// The instance that wrote a version, when a guest did.
fn writer(version: &Version) -> Option<InstanceId> {
    match &version.created_by {
        Some(Principal::Guest { instance, .. }) => Some(*instance),
        _ => None,
    }
}
