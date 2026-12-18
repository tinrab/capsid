use std::{
    fs::{self, File},
    io::Write,
    path::{Component, Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{millis, units::KIB};
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, Launch, RegistryReference, RequestId, Resources, RunSpec, Runtime, Selector,
    api::{CommitRequest, route},
    bundle::Mount,
    image::{
        CatalogEntry, Preparation, State as PreparationState,
        steps::{MAX_INPUT_FILES, Step, Steps, step_image},
    },
};
use capsid_protocol::{ContentDigest, secrets};
use globset::GlobBuilder;
use serde::Serialize;
use tokio::time;

use crate::{
    image::{fetch, wait_preparation},
    instance::{self, Change, create, exec},
    output::Output,
};

const MAX_STEPS_FILE_BYTES: u64 = 256 * KIB;

// Where a step's inputs are, and the directory its script starts in. The
// directory goes before the commit, so the image doesn't keep it.
const INPUTS: &str = "/tmp/capsid-step";

// What the sandbox runs between a step's commands.
const IDLE: &str = "while :; do sleep 3600; done";

// The sandbox outlives a step's own timeout by this much, for the commit.
const COMMIT_MARGIN: Duration = Duration::from_mins(10);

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

    #[arg(long, default_value = "firecracker")]
    runtime: Runtime,
}

#[derive(Serialize)]
pub(crate) struct Built {
    pub(crate) image: String,

    pub(crate) built: usize,

    pub(crate) kept: usize,

    // The images this build committed, in order.
    #[serde(skip)]
    pub(crate) committed: Vec<String>,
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
}

struct Planned<'a> {
    step: &'a Step,

    inputs: Vec<Input>,

    image: String,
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
) -> Result<ExitCode> {
    let steps: Steps = capsid_host::read_toml(&args.steps, MAX_STEPS_FILE_BYTES)?;
    steps.validate()?;
    let directory = fs::canonicalize(&args.steps)?
        .parent()
        .ok_or_else(|| Error::invalid("the steps' file has no directory"))?
        .to_owned();
    let base = base_manifest(client, &args.base, args.runtime, output).await?;
    let chain = Chain {
        source: args.base,
        previous: base.hex().to_owned(),
        steps: &steps.steps,
        directory: &directory,
        file: &args.steps,
        runtime: args.runtime,
    };
    let built = build(client, chain, output).await?;
    output.show(&built, |out| writeln!(out, "{}", built.image))?;
    Ok(ExitCode::SUCCESS)
}

// Builds what no image holds yet, from the last step that has one, and
// returns the name of the image of the last step.
pub(crate) async fn build(client: &Client, chain: Chain<'_>, output: Output) -> Result<Built> {
    let mut planned = Vec::with_capacity(chain.steps.len());
    let mut previous = chain.previous;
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
            image: step_image(&key),
        });
    }

    let catalog: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
    let kept = planned
        .iter()
        .rposition(|planned| ready(&catalog, &planned.image, chain.runtime).is_some())
        .map_or(0, |index| index + 1);
    let mut source = match kept {
        0 => chain.source,
        _ => planned[kept - 1].image.clone(),
    };
    let total = planned.len();
    let mut committed = Vec::new();
    for (index, planned) in planned.iter().enumerate().skip(kept) {
        output.progress(format_args!(
            "step {}/{total}: {}",
            index + 1,
            planned.step.run.lines().next().unwrap_or_default()
        ));
        run_step(client, &source, planned, chain.runtime, output)
            .await
            .map_err(|error| {
                Error::failure(
                    error.category(),
                    format!("step {} of {}: {error}", index + 1, chain.file.display()),
                )
            })?;
        source.clone_from(&planned.image);
        committed.push(planned.image.clone());
    }

    Ok(Built {
        image: source,
        built: total - kept,
        kept,
        committed,
    })
}

// The base's manifest, pulled first when the project sees no such name.
pub(crate) async fn base_manifest(
    client: &Client,
    base: &str,
    runtime: Runtime,
    output: Output,
) -> Result<ContentDigest> {
    let catalog: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
    if let Some(manifest) = ready(&catalog, base, runtime) {
        return Ok(manifest);
    }

    let reference: RegistryReference = base.parse().map_err(|error| {
        Error::not_found(format!(
            "the project sees no image {base} for {runtime}, and it is no registry reference"
        ))
        .with_source(error)
    })?;
    let normalized = reference.to_string();
    fetch(client, reference, runtime, RequestId::new(), output).await?;
    let catalog: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
    ready(&catalog, base, runtime)
        .or_else(|| ready(&catalog, &normalized, runtime))
        .ok_or_else(|| Error::internal(format!("{base} was pulled but is not in the catalog")))
}

// The manifest of an image the project sees under `name`, ready for `runtime`.
pub(crate) fn ready(
    catalog: &[CatalogEntry],
    name: &str,
    runtime: Runtime,
) -> Option<ContentDigest> {
    catalog
        .iter()
        .find_map(|entry| match &entry.preparation.state {
            PreparationState::Ready { image, .. }
                if entry.name == name && entry.preparation.request.runtime == runtime =>
            {
                Some(image.manifest.clone())
            }
            _ => None,
        })
}

// The files `patterns` name below `directory`, sorted, with their digests. A
// path without glob characters names a file or every file below a directory.
fn inputs(directory: &Path, patterns: &[String]) -> Result<Vec<Input>> {
    let mut found = Vec::new();
    for pattern in patterns {
        let matcher = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|error| Error::invalid(format!("input {pattern:?}: {error}")))?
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
    let Ok(metadata) = fs::symlink_metadata(path) else {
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

// Runs one step in a sandbox of `source` and commits it. The sandbox goes
// whether the step passed or not, and a failed step leaves no image.
async fn run_step(
    client: &Client,
    source: &str,
    planned: &Planned<'_>,
    runtime: Runtime,
    output: Output,
) -> Result<()> {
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

    let timeout = Duration::from_secs(step.timeout_s);
    launch.entrypoint = Some("/bin/sh".to_owned());
    launch.argv = vec!["-c".to_owned(), IDLE.to_owned()];
    launch.egress = step.egress;
    launch.secrets = secrets::Delivery {
        environment: step.secrets.clone(),
        ..secrets::Delivery::default()
    };
    launch.lifetime_ms = Some(millis(timeout + COMMIT_MARGIN));
    launch.runtime = runtime;
    launch.resources = Resources {
        vcpus: step.cpus,
        memory_mib: step.memory_mib,
        writable_mib: step.writable_mib,
        gpu: step.gpu_request()?,
        ..Resources::default()
    };
    let request = RequestId::new().to_string();
    let run = RunSpec {
        name: format!("step-{}", &request[..8]).parse()?,
        auto_remove: true,
        sleep_after_ms: None,
        launch,
    };
    let sandbox = create::start(client, run, output).await?;
    let built = commit_step(client, &sandbox, planned, runtime, timeout, output).await;
    let stopped = instance::change(
        client,
        sandbox.id,
        Change::Stop,
        RequestId::new(),
        None,
        output,
    )
    .await;
    built?;
    stopped?;
    Ok(())
}

async fn commit_step(
    client: &Client,
    sandbox: &Instance,
    planned: &Planned<'_>,
    runtime: Runtime,
    timeout: Duration,
    output: Output,
) -> Result<()> {
    let script = if planned.inputs.is_empty() {
        planned.step.run.clone()
    } else {
        format!("cd {INPUTS}\n{}", planned.step.run)
    };
    let argv = vec!["/bin/sh".to_owned(), "-ec".to_owned(), script];
    // no-slop-allow: no-discarded-error -- an elapsed timeout carries nothing but its timeout
    let code = time::timeout(timeout, exec::streamed(client, sandbox, argv))
        .await
        .map_err(|_| {
            Error::timed_out(format!("the script ran longer than {}s", timeout.as_secs()))
        })??;
    if code != ExitCode::SUCCESS {
        return Err(Error::invalid("the script failed; its output is above"));
    }

    if !planned.inputs.is_empty() {
        let argv = ["rm", "-rf", INPUTS].map(str::to_owned).to_vec();
        if exec::streamed(client, sandbox, argv).await? != ExitCode::SUCCESS {
            return Err(Error::internal("the step's inputs could not be removed"));
        }
    }

    let request = CommitRequest {
        request_id: RequestId::new(),
        name: planned.image.clone(),
        runtime: Some(runtime),
        base_process: true,
    };
    let selector: Selector = sandbox.id.to_string().parse()?;
    let preparation: Preparation = client
        .post(&route::instance_commit(&selector), &request)
        .await?;
    wait_preparation(client, preparation, output).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_inputs_match_globs_paths_and_directories_below_the_file() -> Result {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        fs::create_dir_all(root.join("src/deep"))?;
        fs::write(root.join("requirements.txt"), "numpy")?;
        fs::write(root.join("src/a.py"), "a")?;
        fs::write(root.join("src/deep/b.py"), "b")?;
        fs::write(root.join("src/deep/c.txt"), "c")?;

        let names = |patterns: &[&str]| -> Result<Vec<String>> {
            let patterns: Vec<String> = patterns.iter().map(|&p| p.to_owned()).collect();
            Ok(inputs(root, &patterns)?
                .into_iter()
                .map(|input| input.relative)
                .collect())
        };
        assert_eq!(names(&["requirements.txt"])?, ["requirements.txt"]);
        assert_eq!(names(&["src/**/*.py"])?, ["src/a.py", "src/deep/b.py"]);
        assert_eq!(
            names(&["src", "src/a.py"])?,
            ["src/a.py", "src/deep/b.py", "src/deep/c.txt"]
        );
        assert!(names(&["missing.txt"]).is_err());
        assert!(names(&["*.toml"]).is_err());

        let first = inputs(root, &["requirements.txt".to_owned()])?;
        assert_eq!(first[0].digest, ContentDigest::of(b"numpy"));
        Ok(())
    }
}
