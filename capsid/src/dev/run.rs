use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, IsTerminal as _, Write as _},
    num::NonZeroU16,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, IdempotentRequest, InstanceId, Launch, RequestId, Selector,
    access::Principal,
    api::route,
    dataset::{Entry, Inspection as DatasetInspection, Mount, Selected, Version},
    gpu,
    job::{
        Retry, Settings, State as JobState,
        group::{
            CreateRequest, Inspection, MAX_CONCURRENCY, MAX_MEMBERS, Member, Progress,
            Spec as GroupSpec, SubmitRequest,
        },
    },
    workload::{Inspection as WorkloadInspection, Kind},
};
use capsid_protocol::ContentDigest;
use globset::GlobBuilder;
use serde::Serialize;
use tokio::{
    signal::unix::{SignalKind, signal},
    task, time,
};

use crate::{
    dataset,
    dev::{
        Found, build,
        instance::{self, InstanceArgs},
        snapshot, tags, tree_path, workload_spec,
    },
    exit::INTERRUPTED,
    instance::{create, local},
    output::Output,
};

// How often a fanned-out run looks at its group.
const POLL: Duration = Duration::from_secs(2);

// How long a finished run's output may take to be published.
const OUTPUT_TIMEOUT: Duration = Duration::from_mins(2);

#[derive(clap::Args)]
pub(crate) struct RunArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(
        long,
        conflicts_with = "count",
        help = "Run once per file of the snapshot that this glob matches; {} is the path, {stem} its name without the extension"
    )]
    each: Option<String>,

    #[arg(
        long,
        help = "Run N times; {index} and CAPSID_INDEX number the runs from 0"
    )]
    count: Option<u32>,

    #[arg(
        long,
        help = "GPUs, such as any or h100-80gb:1; the run takes gVisor unless the file names a runtime"
    )]
    gpu: Option<gpu::Request>,

    #[arg(
        long,
        help = "A directory of the tree that the runs write; what they wrote is downloaded into it"
    )]
    out: Option<String>,

    #[arg(
        long,
        conflicts_with_all = ["instance", "each", "count", "attach"],
        help = "Run on this machine, through the daemon that `run --local` uses"
    )]
    local: bool,

    #[arg(
        long,
        env = "CAPSID_GUEST_ASSETS",
        help = "The guest asset bundle a --local run starts"
    )]
    guest_assets: Option<PathBuf>,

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
        default_value = "public",
        help = "What the runs may reach; the profile still bounds it"
    )]
    egress: EgressPolicy,

    #[arg(
        long,
        conflicts_with_all = ["each", "count"],
        help = "Follow a fanned-out run that an earlier Ctrl-C left running, by its group's name"
    )]
    attach: Option<String>,

    #[arg(trailing_var_arg = true, required_unless_present = "attach")]
    command: Vec<String>,
}

#[derive(Serialize)]
struct Downloaded {
    directory: String,

    versions: Vec<u32>,

    files: u64,
}

pub(crate) async fn run(
    client: &Client,
    found: &Found,
    args: RunArgs,
    output: Output,
) -> Result<ExitCode> {
    if let Some(out) = &args.out {
        tree_path(out, "--out")?;
    }

    if args.local {
        let assets = args.guest_assets.clone().ok_or_else(|| {
            Error::invalid(
                "--local needs the guest asset bundle: set --guest-assets or CAPSID_GUEST_ASSETS",
            )
        })?;
        return local::with_daemon(&assets, async |client| {
            once(client, found, &args, output).await
        })
        .await;
    }

    let client = &instance::enter(client, found, args.selected.instance.clone()).await?;
    if let Some(group) = &args.attach {
        let group: Selector = group.parse()?;
        return follow(client, found, &group, args.out.as_deref(), output).await;
    }

    if args.each.is_some() || args.count.is_some() {
        return fan_out(client, found, &args, output).await;
    }
    once(client, found, &args, output).await
}

// What every run of a `dev run` shares: the image, the snapshot, and the
// launch they start from.
struct Prepared {
    launch: Launch,

    snapshot: Version,

    snapshot_entries: BTreeMap<String, Entry>,
}

async fn prepare(
    client: &Client,
    found: &Found,
    args: &RunArgs,
    output: Output,
) -> Result<Prepared> {
    let lock = found.lock()?;
    let runtime = found.runtime(args.gpu.is_some());
    let image = build::build(client, found, &lock, runtime, output).await?;
    let snapshot = snapshot::take(client, found, output).await?;
    let sources = found.sources()?;
    let snapshot_entries = dataset::manifest(client, &sources, snapshot.number)
        .await?
        .entries;
    let working_directory = found.file.environment.working_directory.clone();
    let mut launch = found.launch(image, &lock, runtime, args.gpu.clone());
    launch.datasets = vec![Mount {
        dataset: sources.as_str().parse()?,
        version: Selected::Version(snapshot.number),
        target: working_directory.clone(),
        writable: true,
        pinned: None,
    }];
    if let Some(out) = &args.out {
        let outputs = found.outputs()?;
        snapshot::ensure_dataset(client, &outputs).await?;
        launch.datasets.push(Mount {
            dataset: outputs.as_str().parse()?,
            version: Selected::New,
            target: format!("{working_directory}/{}", out.trim_end_matches('/')),
            writable: false,
            pinned: None,
        });
    }

    launch.egress = args.egress;
    launch.tags = tags(found, None)?;
    Ok(Prepared {
        launch,
        snapshot,
        snapshot_entries,
    })
}

fn command(launch: &mut Launch, argv: &[String]) -> Result<()> {
    let (program, rest) = argv
        .split_first()
        .ok_or_else(|| Error::invalid("name the command to run after --"))?;
    launch.entrypoint = Some(program.clone());
    launch.argv = rest.to_vec();
    Ok(())
}

// How the name of a run, or of a fanned-out run's group, starts.
fn run_prefix(found: &Found) -> String {
    format!("dev-{}", found.name())
}

// One run in the foreground: a run is urgent, since someone waits for it.
async fn once(client: &Client, found: &Found, args: &RunArgs, output: Output) -> Result<ExitCode> {
    let mut interrupts = signal(SignalKind::interrupt())?;
    let mut prepared = tokio::select! {
        prepared = prepare(client, found, args, output) => prepared?,
        _ = interrupts.recv() => return Ok(ExitCode::from(INTERRUPTED)),
    };
    command(&mut prepared.launch, &args.command)?;
    let run = create::throwaway(&run_prefix(found), prepared.launch)?;
    let (instance, code) = create::foreground(client, run, output).await?;
    if let Some(out) = &args.out
        && code == ExitCode::SUCCESS
    {
        let outputs = found.outputs()?;
        let mut downloader = Downloader::new(found.root.join(out));
        downloader
            .wait_for(client, &outputs, &BTreeSet::from([instance.id]))
            .await?;
        downloader.report(output)?;
    }
    Ok(code)
}

// The instance that wrote a version, when a guest did.
fn writer(version: &Version) -> Option<InstanceId> {
    match &version.created_by {
        Some(Principal::Guest { instance, .. }) => Some(*instance),
        _ => None,
    }
}

// Downloads outputs into one directory, and remembers what each path held so
// that two runs that wrote one path differently are reported.
struct Downloader {
    directory: PathBuf,

    written: BTreeMap<String, ContentDigest>,

    conflicts: BTreeSet<String>,

    versions: BTreeSet<u32>,

    // The instances whose versions were taken.
    writers: BTreeSet<InstanceId>,

    files: u64,
}

impl Downloader {
    fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            written: BTreeMap::new(),
            conflicts: BTreeSet::new(),
            versions: BTreeSet::new(),
            writers: BTreeSet::new(),
            files: 0,
        }
    }

    // Takes the versions of `outputs` that `instances` wrote and that it has
    // not taken yet.
    async fn take_written(
        &mut self,
        client: &Client,
        outputs: &Selector,
        instances: &BTreeSet<InstanceId>,
    ) -> Result<()> {
        let found: DatasetInspection = client.get(&route::dataset(outputs)).await?;
        for version in found.versions {
            let Some(instance) = writer(&version).filter(|instance| instances.contains(instance))
            else {
                continue;
            };
            if self.versions.contains(&version.number) {
                continue;
            }

            self.take(client, outputs, &version).await?;
            self.writers.insert(instance);
        }
        Ok(())
    }

    // Takes what `instances` write until each has written a version; a run's
    // output is published a little after it ends.
    async fn wait_for(
        &mut self,
        client: &Client,
        outputs: &Selector,
        instances: &BTreeSet<InstanceId>,
    ) -> Result<()> {
        // no-slop-allow: no-discarded-error -- an elapsed timeout carries nothing but its timeout
        time::timeout(OUTPUT_TIMEOUT, async {
            loop {
                self.take_written(client, outputs, instances).await?;
                if instances.is_subset(&self.writers) {
                    return Ok::<_, Error>(());
                }

                time::sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| Error::timed_out("a finished run's output was not published"))??;
        Ok(())
    }

    async fn take(&mut self, client: &Client, outputs: &Selector, version: &Version) -> Result<()> {
        let manifest = dataset::manifest(client, outputs, version.number).await?;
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
            client,
            outputs,
            &self.directory,
            Some(version.number),
            false,
        )
        .await?;
        self.files += got.fetched + got.kept;
        self.versions.insert(version.number);
        Ok(())
    }

    fn report(&self, output: Output) -> Result<()> {
        let downloaded = Downloaded {
            directory: self.directory.display().to_string(),
            versions: self.versions.iter().copied().collect(),
            files: self.files,
        };
        output.show(&downloaded, |out| {
            writeln!(
                out,
                "{} files from {} runs in {}",
                downloaded.files,
                downloaded.versions.len(),
                downloaded.directory
            )
        })?;
        if !self.conflicts.is_empty() {
            let named: Vec<&str> = self.conflicts.iter().map(String::as_str).take(16).collect();
            return Err(Error::conflict(format!(
                "{} files were written by two runs with different contents, such as {}; the last run's copy is in {}",
                self.conflicts.len(),
                named.join(", "),
                self.directory.display()
            )));
        }
        Ok(())
    }
}

// What one job of a fanned-out run substitutes.
struct Job {
    index: usize,

    path: Option<String>,
}

fn jobs(args: &RunArgs, entries: &BTreeMap<String, Entry>) -> Result<Vec<Job>> {
    if let Some(pattern) = &args.each {
        let matcher = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|error| Error::invalid(format!("--each {pattern:?}")).with_source(error))?
            .compile_matcher();
        let jobs: Vec<Job> = entries
            .iter()
            .filter(|(path, entry)| matches!(entry, Entry::File { .. }) && matcher.is_match(path))
            .enumerate()
            .map(|(index, (path, _))| Job {
                index,
                path: Some(path.clone()),
            })
            .collect();
        if jobs.is_empty() {
            return Err(Error::invalid(format!(
                "--each {pattern:?} matches no file of the snapshot"
            )));
        }
        return Ok(jobs);
    }

    let count = args.count.unwrap_or(1);
    if count == 0 {
        return Err(Error::invalid("--count is at least 1"));
    }

    let count = usize::try_from(count)
        .map_err(|error| Error::out_of_range("--count is too large").with_source(error))?;
    Ok((0..count).map(|index| Job { index, path: None }).collect())
}

// `{}`, `{stem}`, and `{index}` in one argument.
fn substitute(argument: &str, job: &Job) -> String {
    let mut value = argument.replace("{index}", &job.index.to_string());
    if let Some(path) = &job.path {
        let stem = Path::new(path)
            .file_stem()
            .map_or_else(String::new, |stem| stem.to_string_lossy().into_owned());
        value = value.replace("{stem}", &stem).replace("{}", path);
    }
    value
}

// One job per input as one job group; the jobs are batch work, and
// preemptible, so someone waiting at a terminal goes first.
async fn fan_out(
    client: &Client,
    found: &Found,
    args: &RunArgs,
    output: Output,
) -> Result<ExitCode> {
    let prepared = prepare(client, found, args, output).await?;
    let jobs = jobs(args, &prepared.snapshot_entries)?;
    let name = create::unique_name(&run_prefix(found));
    if u64::try_from(jobs.len()).is_ok_and(|jobs| jobs > MAX_MEMBERS) {
        return Err(Error::quota_exceeded(format!(
            "a fanned-out run has at most {MAX_MEMBERS} jobs, and this one has {}",
            jobs.len()
        )));
    }

    let most = u16::try_from(jobs.len().min(usize::from(MAX_CONCURRENCY)))
        .map_err(|error| Error::internal("a group's concurrency").with_source(error))?;
    let concurrency = args
        .concurrency
        .or_else(|| NonZeroU16::new(most))
        .ok_or_else(|| Error::internal("a run with no jobs"))?;
    let create = CreateRequest {
        request_id: RequestId::new(),
        spec: GroupSpec {
            name: name.parse()?,
            concurrency,
        },
    };
    let _: Inspection = client.post(route::JOB_GROUPS, &create).await?;
    let group: Selector = name.parse()?;
    output.progress(format_args!(
        "{} jobs in group {name}, {concurrency} at once; snapshot {}",
        jobs.len(),
        prepared.snapshot.number
    ));
    let count = jobs.len().to_string();
    for job in &jobs {
        let mut launch = prepared.launch.clone();
        let argv: Vec<String> = args
            .command
            .iter()
            .map(|argument| substitute(argument, job))
            .collect();
        command(&mut launch, &argv)?;
        launch.preemptible = true;
        launch
            .environment
            .insert("CAPSID_INDEX".to_owned(), job.index.to_string());
        launch
            .environment
            .insert("CAPSID_COUNT".to_owned(), count.clone());
        let settings = Settings {
            retry: if args.retries > 0 {
                Retry::OnFailure
            } else {
                Retry::Never
            },
            max_attempts: args.retries.saturating_add(1),
            ..Settings::default()
        };
        let spec = workload_spec(
            format!("{name}-{}", job.index).parse()?,
            Kind::Job,
            Some(settings),
            launch,
        );
        let submit = SubmitRequest {
            request_id: RequestId::new(),
            spec,
        };
        // A group takes a bounded number of unfinished jobs; the rest wait
        // for room.
        let mut waiting = false;
        loop {
            match client
                .post::<_, WorkloadInspection>(&route::job_group_submit(&group), &submit)
                .await
            {
                Ok(_) => break,
                Err(error) if error.category() == Category::QuotaExceeded => {
                    if !waiting {
                        output.progress(format_args!(
                            "{name}: waiting for room to submit job {}",
                            job.index
                        ));
                        waiting = true;
                    }

                    time::sleep(POLL).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    follow(client, found, &group, args.out.as_deref(), output).await
}

// Follows a group until every job ended, downloading each job's output as it
// finishes. Ctrl-C asks whether to cancel the group or leave it running.
async fn follow(
    client: &Client,
    found: &Found,
    group: &Selector,
    out: Option<&str>,
    output: Output,
) -> Result<ExitCode> {
    let outputs = found.outputs()?;
    let mut downloader = out.map(|out| Downloader::new(found.root.join(out)));
    let mut interrupts = signal(SignalKind::interrupt())?;
    let mut previous = String::new();
    loop {
        let inspection: Inspection = client.get(&route::job_group(group)).await?;
        let status = status(&inspection);
        if status != previous {
            output.progress(format_args!("{}: {status}", inspection.group.spec.name));
            previous = status;
        }

        if let Some(downloader) = &mut downloader {
            let instances: BTreeSet<InstanceId> = inspection
                .members
                .iter()
                .filter_map(|member| member.instance)
                .collect();
            downloader
                .take_written(client, &outputs, &instances)
                .await?;
        }

        if inspection.progress != Progress::Pending {
            let failed: Vec<&Member> = inspection
                .members
                .iter()
                .filter(|member| failed(member))
                .collect();
            for member in &failed {
                match member.instance {
                    Some(instance) => output.progress(format_args!(
                        "{} failed: capsid logs {instance}",
                        member.name
                    )),
                    None => {
                        output.progress(format_args!("{} failed before it started", member.name))
                    }
                }
            }

            // A job that ended since the last look may not have published its
            // output yet.
            if let Some(downloader) = &mut downloader {
                let succeeded: BTreeSet<InstanceId> = inspection
                    .members
                    .iter()
                    .filter(|member| succeeded(member))
                    .filter_map(|member| member.instance)
                    .collect();
                downloader.wait_for(client, &outputs, &succeeded).await?;
                downloader.report(output)?;
            }
            return Ok(match inspection.progress {
                Progress::Succeeded if failed.is_empty() => ExitCode::SUCCESS,
                _ => ExitCode::FAILURE,
            });
        }

        tokio::select! {
            () = time::sleep(POLL) => {}
            _ = interrupts.recv() => {
                if cancel(client, group).await? {
                    output.progress(format_args!("cancelling {group}"));
                } else {
                    output.progress(format_args!(
                        "{group} goes on; `capsid dev run --attach {group}` follows it again"
                    ));
                    return Ok(ExitCode::from(INTERRUPTED));
                }
            }
        }
    }
}

fn failed(member: &Member) -> bool {
    matches!(&member.run.state, JobState::Finished { result } if result.failed())
}

fn succeeded(member: &Member) -> bool {
    matches!(&member.run.state, JobState::Finished { result } if !result.failed())
}

fn status(inspection: &Inspection) -> String {
    let mut queued = 0;
    let mut running = 0;
    let mut done = 0;
    let mut failures = 0;
    for member in &inspection.members {
        match &member.run.state {
            _ if failed(member) => failures += 1,
            JobState::Finished { .. } => done += 1,
            JobState::Pending => queued += 1,
            _ => running += 1,
        }
    }
    format!("{queued} queued, {running} running, {done} done, {failures} failed")
}

// Asks on the terminal whether to cancel the group; without a terminal the
// group goes on.
async fn cancel(client: &Client, group: &Selector) -> Result<bool> {
    if !io::stdin().is_terminal() {
        return Ok(false);
    }

    eprint!("cancel {group}? [y/N] ");
    let answer = task::spawn_blocking(|| {
        let mut line = String::new();
        io::stdin().read_line(&mut line).map(|_| line)
    })
    .await??;
    if !answer.trim().eq_ignore_ascii_case("y") {
        return Ok(false);
    }

    let request = IdempotentRequest {
        request_id: RequestId::new(),
    };
    let _: Inspection = client
        .post(&route::job_group_cancel(group), &request)
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn file() -> Entry {
        Entry::File {
            digest: ContentDigest::of(b""),
            bytes: 0,
            executable: false,
        }
    }

    #[test]
    fn test_each_makes_a_job_per_matching_file_and_fills_placeholders() -> Result {
        let entries = BTreeMap::from([
            ("scenes".to_owned(), Entry::Directory),
            ("scenes/a.blend".to_owned(), file()),
            ("scenes/b.blend".to_owned(), file()),
            ("scenes/b.blend1".to_owned(), file()),
            ("scenes/deep".to_owned(), Entry::Directory),
            ("scenes/deep/c.blend".to_owned(), file()),
        ]);
        let args = RunArgs {
            selected: InstanceArgs { instance: None },
            each: Some("scenes/*.blend".to_owned()),
            count: None,
            gpu: None,
            out: None,
            local: false,
            guest_assets: None,
            concurrency: None,
            retries: 0,
            egress: EgressPolicy::Public,
            attach: None,
            command: Vec::new(),
        };
        let jobs = jobs(&args, &entries)?;
        assert_eq!(jobs.len(), 2);
        assert_eq!(
            substitute("renders/{stem}_####", &jobs[1]),
            "renders/b_####"
        );
        assert_eq!(substitute("{}", &jobs[0]), "scenes/a.blend");
        assert_eq!(substitute("--part={index}", &jobs[1]), "--part=1");
        Ok(())
    }
}
