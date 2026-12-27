mod follow;
mod items;
mod outputs;

use std::{collections::BTreeSet, num::NonZeroU16, process::ExitCode};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    Launch, RequestId, Selector,
    api::route,
    dataset::{Mount, Selected},
    job::{
        Retry, Settings,
        group::{CreateRequest, Inspection, MAX_CONCURRENCY, Spec as GroupSpec, SubmitRequest},
    },
    workload::{Inspection as WorkloadInspection, Kind},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time,
};

use crate::{
    batch::{
        follow::POLL_INTERVAL,
        items::{Job, Template},
        outputs::Downloader,
    },
    dataset,
    exit::INTERRUPTED,
    instance::create,
    output::Output,
    tree::{self, Source},
    workload,
};

#[derive(clap::Args)]
pub(crate) struct BatchArgs {
    #[arg(
        long,
        value_name = "GLOB",
        group = "items",
        help = "Run once per uploaded file that this glob matches; {} is the path, {stem} its name without the extension"
    )]
    each: Option<String>,

    #[arg(
        long,
        value_name = "FILE",
        group = "items",
        help = "Run once per line of this file, or of standard input for -; {} is the line"
    )]
    each_line: Option<String>,

    #[arg(
        long,
        value_name = "N",
        requires = "items",
        default_value_t = NonZeroU16::MIN,
        help = "Give each run up to N files or lines; an argument that is exactly {} becomes one argument for each"
    )]
    batch: NonZeroU16,

    #[arg(
        long,
        value_name = "N",
        conflicts_with = "items",
        help = "Run N times; {index} and CAPSID_INDEX number the runs from 0"
    )]
    count: Option<u32>,

    #[arg(
        long,
        help = "A directory of the tree that the runs write, which starts empty; what they wrote is downloaded into it"
    )]
    out: Option<String>,

    #[arg(
        long,
        help = "How many runs at once; the most a group allows by default"
    )]
    concurrency: Option<NonZeroU16>,

    #[arg(
        long,
        default_value_t = 0,
        help = "How many times a failed run is tried again"
    )]
    retries: u16,

    #[arg(
        long,
        value_name = "GROUP",
        conflicts_with_all = ["items", "count"],
        help = "Follow a fanned-out run that an earlier Ctrl-C left running, by its group's name"
    )]
    attach: Option<String>,
}

// A command that runs on a snapshot of a tree, once or once per item, and
// whose output comes back into the tree.
pub(crate) struct Batch<'a> {
    pub(crate) client: &'a Client,

    pub(crate) args: &'a BatchArgs,

    pub(crate) source: Source,

    // The dataset that takes what the runs write, until it is downloaded.
    pub(crate) outputs: Selector,

    // Where the runs find the tree.
    pub(crate) working_directory: String,

    // The program to start, or the image's own, and its arguments, both before
    // the items are filled in.
    pub(crate) entrypoint: Option<String>,

    pub(crate) argv: Vec<String>,

    // How the names of the runs and their groups start.
    pub(crate) prefix: String,

    // What the user typed, such as `capsid dev run`.
    pub(crate) command: &'static str,

    pub(crate) output: Output,
}

impl Batch<'_> {
    // `launch` prepares what every run starts from, and is only called once
    // the arguments are known to be good.
    pub(crate) async fn run(
        mut self,
        launch: impl AsyncFnOnce() -> Result<Launch>,
    ) -> Result<ExitCode> {
        if let Some(out) = &self.args.out {
            tree::check_path(out, "--out")?;
            self.source.selection.output = Some(out.clone());
        }

        if let Some(group) = &self.args.attach {
            return self.follow(&group.parse()?, &[]).await;
        }

        let template = Template {
            entrypoint: self.entrypoint.as_deref(),
            argv: &self.argv,
        };
        match items::jobs(self.args, &self.source, template)? {
            Some(jobs) => self.fan_out(&jobs, launch).await,
            None => self.once(launch).await,
        }
    }

    // One run in the foreground: a run is urgent, since someone waits for it.
    async fn once(&self, launch: impl AsyncFnOnce() -> Result<Launch>) -> Result<ExitCode> {
        let mut interrupts = signal(SignalKind::interrupt())?;
        let mut launch = tokio::select! {
            launch = self.prepare(launch) => launch?,
            _ = interrupts.recv() => return Ok(ExitCode::from(INTERRUPTED)),
        };
        launch.entrypoint.clone_from(&self.entrypoint);
        launch.argv.clone_from(&self.argv);
        let run = create::throwaway(&self.prefix, launch)?;
        let Some((instance, code)) = create::foreground(self.client, run, self.output).await?
        else {
            return Ok(ExitCode::from(INTERRUPTED));
        };
        match self.downloader() {
            Some(downloader) if code == ExitCode::SUCCESS => {
                downloader
                    .finish(&BTreeSet::from([instance.id]), self.output)
                    .await
            }
            _ => Ok(code),
        }
    }

    // One job per item, or per batch of them, as one job group; the jobs are
    // preemptible, so someone waiting at a terminal goes first.
    async fn fan_out(
        &self,
        jobs: &[Job],
        launch: impl AsyncFnOnce() -> Result<Launch>,
    ) -> Result<ExitCode> {
        let most = u16::try_from(jobs.len().min(usize::from(MAX_CONCURRENCY)))
            .map_err(|error| Error::internal("a group's concurrency").with_source(error))?;
        let concurrency = self
            .args
            .concurrency
            .or_else(|| NonZeroU16::new(most))
            .ok_or_else(|| Error::internal("a run with no jobs"))?;
        let launch = self.prepare(launch).await?;
        let name = create::unique_name(&self.prefix);
        let create = CreateRequest {
            request_id: RequestId::new(),
            spec: GroupSpec {
                name: name.parse()?,
                concurrency,
            },
        };
        let _: Inspection = self.client.post(route::JOB_GROUPS, &create).await?;
        let group: Selector = name.parse()?;
        self.output.progress(format_args!(
            "{} jobs in group {name}, up to {concurrency} at once",
            jobs.len()
        ));
        for job in jobs {
            let mut launch = launch.clone();
            launch.entrypoint.clone_from(&job.entrypoint);
            launch.argv.clone_from(&job.argv);
            launch.preemptible = true;
            launch
                .environment
                .insert("CAPSID_INDEX".to_owned(), job.index.to_string());
            launch
                .environment
                .insert("CAPSID_COUNT".to_owned(), jobs.len().to_string());
            self.submit(&group, job, launch).await?;
        }

        self.follow(&group, jobs).await
    }

    // A group takes a bounded number of unfinished jobs; the rest wait here
    // for room.
    async fn submit(&self, group: &Selector, job: &Job, launch: Launch) -> Result<()> {
        let settings = Settings {
            retry: if self.args.retries > 0 {
                Retry::OnFailure
            } else {
                Retry::Never
            },
            max_attempts: self.args.retries.saturating_add(1),
            ..Settings::default()
        };
        let submit = SubmitRequest {
            request_id: RequestId::new(),
            spec: workload::single(job.name(group).parse()?, Kind::Job, Some(settings), launch),
        };
        let mut waiting = false;
        loop {
            match self
                .client
                .post::<_, WorkloadInspection>(&route::job_group_submit(group), &submit)
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) if error.category() == Category::QuotaExceeded => {
                    if !waiting {
                        self.output.progress(format_args!(
                            "{group}: waiting for room to submit job {}",
                            job.index
                        ));
                        waiting = true;
                    }

                    time::sleep(POLL_INTERVAL).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    // What the runs start from, with the tree and the directory for their
    // output mounted.
    async fn prepare(&self, launch: impl AsyncFnOnce() -> Result<Launch>) -> Result<Launch> {
        let mut launch = launch().await?;
        let snapshot = tree::take(self.client, &self.source, self.output).await?;
        launch.datasets = vec![Mount {
            dataset: self.source.dataset.as_str().parse()?,
            version: Selected::Version(snapshot.number),
            target: self.working_directory.clone(),
            writable: true,
            pinned: None,
        }];
        if let Some(out) = &self.args.out {
            dataset::ensure(self.client, &self.outputs).await?;
            launch.datasets.push(Mount {
                dataset: self.outputs.as_str().parse()?,
                version: Selected::New,
                target: format!("{}/{}", self.working_directory, out.trim_end_matches('/')),
                writable: false,
                pinned: None,
            });
        }
        Ok(launch)
    }

    fn downloader(&self) -> Option<Downloader<'_>> {
        self.args
            .out
            .as_ref()
            .map(|out| Downloader::new(self.client, &self.outputs, self.source.root.join(out)))
    }
}
