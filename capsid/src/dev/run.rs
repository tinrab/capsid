use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, IsTerminal as _, Write as _},
    num::NonZeroU16,
    path::{Component, Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, IdempotentRequest, InstanceId, Launch, RequestId, Resources, RunSpec, Selector,
    access::Principal,
    api::route,
    dataset::{Entry, Inspection as DatasetInspection, Mount, Selected, Version},
    dev::Lock,
    gpu,
    job::{
        RetryPolicy, Settings, State as JobState,
        group::{
            CreateRequest, Inspection, MAX_CONCURRENCY, MAX_MEMBERS, Member, Progress,
            Spec as GroupSpec, SubmitRequest,
        },
    },
    workload::{self, Inspection as WorkloadInspection},
};
use capsid_protocol::ContentDigest;
use globset::GlobBuilder;
use serde::Serialize;
use tokio::{
    signal::unix::{SignalKind, signal},
    task, time,
};

use crate::{
    dataset::{self, get},
    dev::{Found, build, person, snapshot, tags},
    instance::{create, local},
    output::Output,
};

// How often a fanned-out run looks at its group.
const POLL: Duration = Duration::from_secs(2);

// How long a finished run's output may take to be published.
const OUTPUT_TIMEOUT: Duration = Duration::from_mins(2);

// The status of a run that Ctrl-C left running, as a shell reports SIGINT.
const INTERRUPTED: u8 = 130;

#[derive(clap::Args)]
pub(crate) struct RunArgs {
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
        conflicts_with_all = ["each", "count", "attach"],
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
        check_out(out)?;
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

    if let Some(group) = &args.attach {
        let group: Selector = group.parse()?;
        return follow(client, found, &group, args.out.as_deref(), output).await;
    }

    if args.each.is_some() || args.count.is_some() {
        return fan_out(client, found, &args, output).await;
    }
    once(client, found, &args, output).await
}

// `--out` is a relative path inside the tree.
fn check_out(out: &str) -> Result<()> {
    let path = Path::new(out);
    if out.is_empty()
        || path.is_absolute()
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(Error::invalid(
            "--out is a directory of the tree, such as renders/",
        ));
    }
    Ok(())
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
    let lock: Lock = found.lock()?;
    let runtime = found.runtime(args.gpu.is_some());
    let image = build::build(client, found, &lock, runtime, output).await?;
    let snapshot = snapshot::take(client, found, output).await?;
    let sources: Selector = found.sources().parse()?;
    let snapshot_entries = dataset::manifest(client, &sources, snapshot.number)
        .await?
        .entries;
    let environment = &found.file.environment;
    let working_directory = environment.working_directory.clone();
    let mut datasets = vec![Mount {
        dataset: found.sources().parse()?,
        version: Selected::Version(snapshot.number),
        target: working_directory.clone(),
        writable: true,
        pinned: None,
    }];
    if let Some(out) = &args.out {
        snapshot::ensure_dataset(client, &found.outputs()).await?;
        datasets.push(Mount {
            dataset: found.outputs().parse()?,
            version: Selected::New,
            target: format!("{working_directory}/{}", out.trim_end_matches('/')),
            writable: false,
            pinned: None,
        });
    }

    let person = person(client).await?;
    let mut launch = Launch::new(image);
    launch.environment = found.variables(&lock).into_iter().collect();
    launch.working_directory = Some(working_directory);
    launch.datasets = datasets;
    launch.egress = args.egress;
    launch.runtime = runtime;
    launch.resources = Resources {
        vcpus: environment.vcpus,
        memory_mib: environment.memory_mib,
        writable_mib: environment.writable_mib,
        gpu: args.gpu.clone(),
        ..Resources::default()
    };
    launch.tags = tags(found, &person, None)?;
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

// One run in the foreground: a run is urgent, since someone waits for it.
async fn once(client: &Client, found: &Found, args: &RunArgs, output: Output) -> Result<ExitCode> {
    let mut prepared = prepare(client, found, args, output).await?;
    command(&mut prepared.launch, &args.command)?;
    let request = RequestId::new().to_string();
    let run = RunSpec {
        name: format!("dev-{}-{}", found.name(), &request[..8]).parse()?,
        auto_remove: true,
        sleep_after_ms: None,
        launch: prepared.launch,
    };
    let (instance, code) = create::foreground(client, run, output).await?;
    if let Some(out) = &args.out
        && code == ExitCode::SUCCESS
    {
        let outputs: Selector = found.outputs().parse()?;
        let wanted = BTreeSet::from([instance.id]);
        // no-slop-allow: no-discarded-error -- an elapsed timeout carries nothing but its timeout
        let version = time::timeout(OUTPUT_TIMEOUT, async {
            loop {
                if let Some(version) = written(client, &outputs, &wanted, &BTreeSet::new())
                    .await?
                    .into_iter()
                    .next()
                {
                    return Ok::<_, Error>(version);
                }

                time::sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| Error::timed_out("the run's output was not published"))??;
        let mut downloader = Downloader::new(found.root.join(out));
        downloader.take(client, &outputs, &version).await?;
        downloader.report(output)?;
    }
    Ok(code)
}

// The versions of `outputs` that `instances` wrote, other than `seen`.
async fn written(
    client: &Client,
    outputs: &Selector,
    instances: &BTreeSet<InstanceId>,
    seen: &BTreeSet<u32>,
) -> Result<Vec<Version>> {
    let found: DatasetInspection = client.get(&route::dataset(outputs)).await?;
    Ok(found
        .versions
        .into_iter()
        .filter(|version| !seen.contains(&version.number))
        .filter(|version| {
            matches!(&version.created_by, Some(Principal::Guest { instance }) if instances.contains(instance))
        })
        .collect())
}

// Downloads outputs into one directory, and remembers what each path held so
// that two runs that wrote one path differently are reported.
struct Downloader {
    directory: PathBuf,

    written: BTreeMap<String, ContentDigest>,

    conflicts: BTreeSet<String>,

    versions: Vec<u32>,

    files: u64,
}

impl Downloader {
    fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            written: BTreeMap::new(),
            conflicts: BTreeSet::new(),
            versions: Vec::new(),
            files: 0,
        }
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

        let got = get(
            client,
            outputs,
            &self.directory,
            Some(version.number),
            false,
        )
        .await?;
        self.files += got.fetched + got.kept;
        self.versions.push(version.number);
        Ok(())
    }

    fn report(&self, output: Output) -> Result<()> {
        let downloaded = Downloaded {
            directory: self.directory.display().to_string(),
            versions: self.versions.clone(),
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
            .map_err(|error| Error::invalid(format!("--each {pattern:?}: {error}")))?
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
    let request = RequestId::new().to_string();
    let name = format!("dev-{}-{}", found.name(), &request[..8]);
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
                RetryPolicy::OnFailure
            } else {
                RetryPolicy::Never
            },
            max_attempts: args.retries.saturating_add(1),
            ..Settings::default()
        };
        let spec = job_spec(&format!("{name}-{}", job.index), launch, settings)?;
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

// A job's manifest, as `capsid job-group submit` reads it from a file.
fn job_spec(name: &str, launch: Launch, settings: Settings) -> Result<workload::Spec> {
    let mut value = serde_json::to_value(&launch)?;
    let fields = value
        .as_object_mut()
        .ok_or_else(|| Error::internal("a launch is not an object"))?;
    fields.insert("name".to_owned(), name.into());
    fields.insert("kind".to_owned(), "job".into());
    fields.insert("job".to_owned(), serde_json::to_value(&settings)?);
    Ok(serde_json::from_value(value)?)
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
    let outputs: Selector = found.outputs().parse()?;
    let mut downloader = out.map(|out| Downloader::new(found.root.join(out)));
    let mut seen = BTreeSet::new();
    let mut interrupts = signal(SignalKind::interrupt())?;
    let mut previous = String::new();
    loop {
        let inspection: Inspection = client.get(&route::job_group(group)).await?;
        let status = status(&inspection);
        if status != previous {
            eprintln!("{}: {status}", inspection.group.spec.name);
            previous = status;
        }

        if let Some(downloader) = &mut downloader {
            let instances: BTreeSet<InstanceId> = inspection
                .members
                .iter()
                .filter_map(|member| member.instance)
                .collect();
            for version in written(client, &outputs, &instances, &seen).await? {
                seen.insert(version.number);
                downloader.take(client, &outputs, &version).await?;
            }
        }

        if inspection.progress != Progress::Pending {
            let failed: Vec<&Member> = inspection
                .members
                .iter()
                .filter(|member| failed(member))
                .collect();
            for member in &failed {
                match member.instance {
                    Some(instance) => eprintln!("{} failed: capsid logs {instance}", member.name),
                    None => eprintln!("{} failed before it started", member.name),
                }
            }

            if let Some(downloader) = &downloader {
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
                    eprintln!("cancelling {group}");
                } else {
                    eprintln!("{group} goes on; `capsid dev run --attach {group}` follows it again");
                    return Ok(ExitCode::from(INTERRUPTED));
                }
            }
        }
    }
}

fn failed(member: &Member) -> bool {
    matches!(&member.run.state, JobState::Finished { result } if result.failed())
}

fn status(inspection: &Inspection) -> String {
    let mut queued = 0;
    let mut running = 0;
    let mut done = 0;
    let mut failures = 0;
    for member in &inspection.members {
        match &member.run.state {
            JobState::Finished { result } if result.failed() => failures += 1,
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

    #[test]
    fn test_out_is_a_directory_inside_the_tree() {
        assert!(check_out("renders/").is_ok());
        assert!(check_out("out/frames").is_ok());
        for out in ["", "/tmp", "../up", "a/../b", "./renders"] {
            assert!(check_out(out).is_err(), "{out}");
        }
    }
}
