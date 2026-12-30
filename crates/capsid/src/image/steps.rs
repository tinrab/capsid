use std::{
    fs::{self, File},
    path::{Component, Path, PathBuf},
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{Category, IgnoreNotFound, millis, units::KIB};
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, Launch, RequestId, Resources, Runtime, Validate as _,
    api::{RunRequest, route},
    bundle::Mount,
    image::steps::{CommitStepRequest, MAX_INPUT_FILES, Step, StepImage, StepTarget, Steps},
};
use capsid_protocol::{ContentDigest, secrets};
use futures_util::future::try_join_all;
use globset::GlobBuilder;
use serde::Serialize;

use crate::{
    definition::read_toml_within,
    image::latest,
    instance::{create, exec, shell},
    output::Output,
    runtime,
};

const MAX_STEPS_FILE_BYTES: u64 = 256 * KIB;

// Where a step's inputs are, and the directory its script starts in. The
// directory goes before the commit, so the image doesn't keep it.
const INPUTS: &str = "/tmp/capsid-step";

// The sandbox outlives a step's own timeout by this much, for the commit.
const COMMIT_MARGIN: Duration = Duration::from_mins(10);

// How long the sandbox of a step that failed stays with `--keep-failed`.
const FAILED_TTL: Duration = Duration::from_hours(1);

#[derive(Debug, Clone, Copy, Default, clap::Args)]
pub(crate) struct StepOptions {
    #[arg(long, help = "Run every step again, on the base image as it is now")]
    refresh: bool,

    #[arg(
        long,
        help = "Leave the sandbox of a step that fails running for an hour, and name it in the error"
    )]
    keep_failed: bool,
}

#[derive(clap::Args)]
pub(crate) struct BuildStepsArgs {
    #[arg(
        long,
        help = "The image the first step starts from: a name the project sees, or a registry reference to pull"
    )]
    base: String,

    #[arg(
        long,
        help = "A TOML file of [[steps]] tables; their inputs are paths and globs relative to its directory"
    )]
    steps: PathBuf,

    #[arg(
        long,
        help = "The runtime to run the steps in; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[command(flatten)]
    options: StepOptions,
}

#[derive(Serialize)]
pub(crate) struct Built {
    // The digest of the last step's image, or the base without any steps.
    pub(crate) image: String,

    built: usize,

    kept: usize,
}

// A chain of steps over an image: `source` is the image the first step runs
// in, and `previous` the key the first step's key follows.
pub(crate) struct Chain<'a> {
    pub(crate) source: String,

    pub(crate) previous: String,

    pub(crate) steps: &'a [Step],

    // Where the steps' inputs are relative to, and what errors name.
    pub(crate) directory: &'a Path,

    pub(crate) file: &'a Path,

    pub(crate) runtime: Runtime,

    // Whether the projects below use the steps too.
    pub(crate) shared: bool,

    pub(crate) options: StepOptions,
}

struct Planned<'a> {
    step: &'a Step,

    inputs: Vec<Input>,

    target: StepTarget,
}

struct Input {
    relative: String,

    path: PathBuf,

    digest: ContentDigest,
}

pub(crate) async fn build_steps(
    client: &Client,
    args: BuildStepsArgs,
    output: Output,
) -> Result<()> {
    let steps: Steps = read_toml_within(&args.steps, MAX_STEPS_FILE_BYTES)?;
    steps.validate()?;
    let directory = fs::canonicalize(&args.steps)?
        .parent()
        .ok_or_else(|| Error::invalid("the steps' file has no directory"))?
        .to_owned();
    let runtime = runtime::choose(client, args.runtime, false).await?;
    let base = latest(client, &args.base, output).await?;
    let chain = Chain {
        source: args.base,
        previous: base.hex().to_owned(),
        steps: &steps.steps,
        directory: &directory,
        file: &args.steps,
        runtime,
        shared: false,
        options: args.options,
    };
    let built = build(client, chain, output).await?;
    output.line(&built, &built.image)?;
    Ok(())
}

// Runs the steps after the last one that the project already has.
pub(crate) async fn build(client: &Client, chain: Chain<'_>, output: Output) -> Result<Built> {
    let mut planned = Vec::with_capacity(chain.steps.len());
    let mut previous = chain.previous.clone();
    for step in chain.steps {
        let inputs = inputs(chain.directory, &step.inputs)?;
        let pairs: Vec<(String, ContentDigest)> = inputs
            .iter()
            .map(|input| (input.relative.clone(), input.digest.clone()))
            .collect();
        let key = step.key(&previous, &pairs);
        key.hex().clone_into(&mut previous);
        planned.push(Planned {
            step,
            inputs,
            target: StepTarget {
                key,
                shared: chain.shared,
            },
        });
    }

    // Asks for every step, which notes that the build uses each of them.
    let made = if chain.options.refresh {
        Vec::new()
    } else {
        try_join_all(planned.iter().map(|step| find(client, &step.target.key))).await?
    };
    let last = made
        .into_iter()
        .enumerate()
        .rev()
        .find_map(|(index, made)| Some((index + 1, made?)));
    let (kept, mut source) = match last {
        Some((kept, made)) => (kept, made.image.to_string()),
        None => (0, chain.source.clone()),
    };
    let total = planned.len();
    for (index, planned) in planned.iter().enumerate().skip(kept) {
        output.progress(format_args!(
            "step {}/{total}: {}",
            index + 1,
            planned.step.run.lines().next().unwrap_or_default()
        ));
        let made = run_step(client, &source, planned, &chain, output)
            .await
            .map_err(|error| {
                Error::failure(
                    error.category(),
                    format!("step {} of {}", index + 1, chain.file.display()),
                )
                .with_source(error)
            })?;
        source = made.image.to_string();
    }

    Ok(Built {
        image: source,
        built: total - kept,
        kept,
    })
}

// What the project, or one above it that shares its steps, has for a step.
pub(crate) async fn find(client: &Client, key: &ContentDigest) -> Result<Option<StepImage>> {
    match client.get(&route::image_step(key)).await {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.category() == Category::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

// The files `patterns` name below `directory`, sorted, with their digests. A
// path without glob characters names a file or every file below a directory.
fn inputs(directory: &Path, patterns: &[String]) -> Result<Vec<Input>> {
    let mut found = Vec::new();
    for pattern in patterns {
        let matcher = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|error| Error::invalid(format!("input {pattern:?}")).with_source(error))?
            .compile_matcher();
        let literal = literal_prefix(pattern);
        let start = directory.join(&literal);
        let mut matched = Vec::new();
        walk(&start, &mut matched)?;
        let before = found.len();
        for path in matched {
            // no-slop-allow: no-discarded-error -- the walk starts below `directory`, so this never fails
            let relative = path
                .strip_prefix(directory)
                .map_err(|_| Error::internal("an input left the steps' directory"))?
                .to_string_lossy()
                .into_owned();
            let whole = literal.as_os_str().len() == pattern.len();
            if whole || matcher.is_match(&relative) {
                found.push((relative, path));
            }
        }

        if found.len() == before {
            return Err(Error::invalid(format!("input {pattern:?} matches no file")));
        }

        if found.len() > MAX_INPUT_FILES {
            return Err(Error::invalid(format!(
                "a step reads at most {MAX_INPUT_FILES} input files"
            )));
        }
    }

    found.sort();
    found.dedup();
    found
        .into_iter()
        .map(|(relative, path)| {
            let digest = ContentDigest::read(File::open(&path)?)?;
            Ok(Input {
                relative,
                path,
                digest,
            })
        })
        .collect()
}

// The components of `pattern` before the first that has a glob character.
fn literal_prefix(pattern: &str) -> PathBuf {
    Path::new(pattern)
        .components()
        .take_while(|part| {
            !matches!(part, Component::Normal(name)
                if name.to_string_lossy().contains(['*', '?', '[', '{']))
        })
        .collect()
}

// The regular files at or below `path`; links are not followed.
fn walk(path: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    let Some(metadata) = fs::symlink_metadata(path).ignore_not_found()? else {
        return Ok(());
    };
    if metadata.is_file() {
        files.push(path.to_owned());
    } else if metadata.is_dir() {
        for entry in fs::read_dir(path)? {
            walk(&entry?.path(), files)?;
            if files.len() > MAX_INPUT_FILES {
                return Err(Error::invalid(format!(
                    "{} holds more than {MAX_INPUT_FILES} files",
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

// Runs one step in a sandbox of `source` and commits it. A failed step leaves
// no image, and no sandbox unless the build keeps those.
async fn run_step(
    client: &Client,
    source: &str,
    planned: &Planned<'_>,
    chain: &Chain<'_>,
    output: Output,
) -> Result<StepImage> {
    let step = planned.step;
    let mut launch = Launch::new(source.to_owned());
    if !planned.inputs.is_empty() {
        let staging = tempfile::tempdir()?;
        for input in &planned.inputs {
            let target = staging.path().join(&input.relative);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }

            fs::copy(&input.path, &target)?;
        }

        let bundle = client.import_bundle(staging.path()).await?;
        launch.bundles = vec![Mount {
            bundle: bundle.id,
            target: INPUTS.to_owned(),
        }];
    }

    let timeout = Duration::from_millis(step.timeout_ms);
    launch.egress.clone_from(&step.egress);
    launch.secrets = secrets::Delivery {
        environment: step.secrets.clone(),
        ..secrets::Delivery::default()
    };
    let mut lifetime = timeout + COMMIT_MARGIN;
    if chain.options.keep_failed {
        lifetime += FAILED_TTL;
    }

    launch.lifetime_ms = Some(millis(lifetime));
    launch.runtime = chain.runtime;
    launch.resources = Resources {
        vcpus: step.vcpus,
        memory_mib: step.memory_mib,
        writable_mib: step.writable_mib,
        gpu: step.gpu_request()?,
        ..Resources::default()
    };
    shell::idle(&mut launch);
    let request = RunRequest {
        request_id: RequestId::new(),
        run: create::throwaway("step", launch)?,
    };
    let sandbox = create::start(client, request, output).await?;
    let made = commit_step(client, &sandbox, planned, timeout).await;
    match made {
        Err(error) if chain.options.keep_failed => Err(kept(&sandbox, error)),
        made => create::finish(client, &sandbox, made, output).await,
    }
}

// Says where the sandbox of a failed step is, which goes with its lifetime.
fn kept(sandbox: &Instance, failure: Error) -> Error {
    let id = sandbox.id;
    Error::failure(
        failure.category(),
        format!("its sandbox stays for an hour; look around with `capsid exec -it {id} sh`"),
    )
    .with_source(failure)
}

async fn commit_step(
    client: &Client,
    sandbox: &Instance,
    planned: &Planned<'_>,
    timeout: Duration,
) -> Result<StepImage> {
    let script = if planned.inputs.is_empty() {
        planned.step.run.clone()
    } else {
        format!("cd {INPUTS}\n{}", planned.step.run)
    };
    shell::run_script(client, sandbox, "the script", script, timeout).await?;
    if !planned.inputs.is_empty() {
        let argv = ["rm", "-rf", INPUTS].map(str::to_owned).to_vec();
        if !exec::streamed(client, sandbox, argv, None)
            .await?
            .succeeded()
        {
            return Err(Error::internal("the step's inputs could not be removed"));
        }
    }

    let request = CommitStepRequest {
        step: planned.target.clone(),
        script: planned.step.run.clone(),
    };
    Ok(client
        .post(&route::instance_commit_step(sandbox.id), &request)
        .await?)
}
