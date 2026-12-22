mod build;
mod instance;
mod lock;
mod nix;
mod preview;
mod push;
mod run;
mod snapshot;

use std::{
    collections::BTreeMap,
    env, fs,
    io::Write as _,
    path::{Component, Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Launch, Resources, Runtime, Selector,
    access::{Principal, Whoami},
    cluster::Labels,
    dev::{FILE, File, LOCK, Lock, MAX_FILE_BYTES, MAX_LOCK_BYTES},
    gpu,
    job::Settings,
    workload::{self, Kind, Template},
};
use capsid_protocol::{ContentDigest, read_bounded};
use clap::Subcommand;

use crate::{
    dev::instance::{commands, prebuild},
    output::Output,
};

// The tags every sandbox, job, and service of `capsid dev` carries.
pub(crate) const TAG_ENVIRONMENT: &str = "dev.environment";

const INSTANCE_PREFIX: &str = "dev-";

// The longest DNS label, which a project's name is.
const MAX_INSTANCE_NAME: usize = 63;

const DIGEST_DIGITS: usize = 8;

const TAG_INSTANCE: &str = "dev.instance";

// The `PATH` of most images, which the packages' directories go ahead of.
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Pin the base image and the closure of the packages in capsid.lock; runs Nix in a sandbox to name the store paths"
    )]
    Lock(instance::InstanceArgs),

    #[command(
        about = "Build the environment's image if the instance's project and those above it lack it, and print its name"
    )]
    Build(instance::InstanceArgs),

    #[command(about = "Run a command on a snapshot of the working tree, once or once per input")]
    Run(run::RunArgs),

    #[command(
        about = "Start an instance of the environment: a child project with the file's services and a box with /work"
    )]
    Up(instance::UpArgs),

    #[command(about = "Copy a running instance into projects below it, each starting where it is")]
    Fork(prebuild::ForkArgs),

    #[command(
        about = "Save a box after its first start and the [dev] prebuild commands, for new boxes below to start from"
    )]
    Prebuild(prebuild::PrebuildArgs),

    #[command(about = "Stop an instance's box and services; --purge removes its project")]
    Down(instance::DownArgs),

    #[command(about = "The instances below the current project")]
    Ls,

    #[command(about = "Push the working tree to an instance's box, then run a command there")]
    Exec(commands::ExecArgs),

    #[command(about = "A shell in an instance's box, after a push")]
    Shell(instance::InstanceArgs),

    #[command(about = "Push the working tree to an instance's box; --watch keeps pushing")]
    Sync(commands::SyncArgs),

    #[command(about = "Copy a path from an instance's box into the working tree")]
    Pull(commands::PullArgs),

    #[command(about = "The box's changes to tracked files, as a patch")]
    Diff(instance::InstanceArgs),

    #[command(about = "Forward ports of an instance's box to this machine's loopback")]
    Forward(commands::ForwardArgs),

    #[command(about = "Open a port of an instance's box in the browser")]
    Open(commands::OpenArgs),
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    let found = Found::load()?;
    match command {
        Command::Lock(selected) => {
            let instance = instance::enter(client, &found, selected.instance).await?;
            lock::lock(&instance, &found, output).await
        }
        Command::Build(selected) => {
            let lock = found.lock()?;
            let instance = instance::enter(client, &found, selected.instance).await?;
            let runtime = found.runtime(false);
            let image = build::build(&instance, &found, &lock, runtime, output).await?;
            output.show(&image, |out| writeln!(out, "{image}"))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Run(args) => run::run(client, &found, args, output).await,
        Command::Up(args) => instance::up(client, &found, args, output).await,
        Command::Fork(args) => prebuild::fork(client, &found, args, output).await,
        Command::Prebuild(args) => prebuild::prebuild(client, &found, args, output).await,
        Command::Down(args) => instance::down(client, args, output).await,
        Command::Ls => instance::list(client, output).await,
        Command::Exec(args) => commands::exec(client, &found, args, output).await,
        Command::Shell(selected) => commands::login(client, &found, selected, output).await,
        Command::Sync(args) => commands::sync(client, &found, args, output).await,
        Command::Pull(args) => commands::pull(client, &found, args, output).await,
        Command::Diff(selected) => commands::diff(client, &found, selected).await,
        Command::Forward(args) => commands::forward(client, &found, args, output).await,
        Command::Open(args) => commands::open(client, &found, args, output).await,
    }
}

// The environment file and the working tree it roots.
pub(crate) struct Found {
    pub(crate) path: PathBuf,

    pub(crate) root: PathBuf,

    pub(crate) file: File,
}

impl Found {
    // `capsid.toml` in the current directory or the nearest one above it.
    fn load() -> Result<Self> {
        let start = env::current_dir()?;
        let path = start
            .ancestors()
            .map(|directory| directory.join(FILE))
            .find(|path| path.is_file())
            .ok_or_else(|| {
                Error::not_found(format!(
                    "no {FILE} in {} or a directory above it",
                    start.display()
                ))
            })?;
        let text = read_text(&path, MAX_FILE_BYTES)?;
        let file = File::parse(&path, &text)?;
        let root = path
            .parent()
            .ok_or_else(|| Error::internal("the environment file has no directory"))?
            .to_owned();
        Ok(Self { path, root, file })
    }

    fn lock_path(&self) -> PathBuf {
        self.root.join(LOCK)
    }

    // The lock, which must have been written from the file as it is.
    pub(crate) fn lock(&self) -> Result<Lock> {
        let path = self.lock_path();
        if !path.is_file() {
            return Err(Error::precondition_failed(format!(
                "{} has no {LOCK}; run `capsid dev lock`",
                self.path.display()
            )));
        }

        let lock = Lock::parse(&path, &read_text(&path, MAX_LOCK_BYTES)?)?;
        if !lock.matches(&self.file) {
            return Err(Error::precondition_failed(format!(
                "{LOCK} was written for another image or other packages than {FILE} names; run `capsid dev lock`"
            )));
        }
        Ok(lock)
    }

    pub(crate) fn name(&self) -> &str {
        self.file.environment.name.as_str()
    }

    // The dataset that holds the snapshots of the working tree.
    pub(crate) fn sources(&self) -> Result<Selector> {
        Ok(format!("dev-src-{}", self.name()).parse()?)
    }

    // The dataset that runs write their outputs to.
    pub(crate) fn outputs(&self) -> Result<Selector> {
        Ok(format!("dev-out-{}", self.name()).parse()?)
    }

    // The runtime of a run: the file's, or gVisor for a GPU, since Firecracker
    // takes none.
    pub(crate) fn runtime(&self, gpu: bool) -> Runtime {
        match (self.file.environment.runtime, gpu) {
            (Some(runtime), _) => runtime,
            (None, true) => Runtime::Gvisor,
            (None, false) => Runtime::Firecracker,
        }
    }

    // What the runs and the box start from: the image with the environment's
    // variables, working directory, and resources.
    pub(crate) fn launch(
        &self,
        image: String,
        lock: &Lock,
        runtime: Runtime,
        gpu: Option<gpu::Request>,
    ) -> Launch {
        let environment = &self.file.environment;
        let mut launch = Launch::new(image);
        launch.environment = self.variables(lock).into_iter().collect();
        launch.secrets.environment = environment.secrets.clone();
        launch.working_directory = Some(environment.working_directory.clone());
        launch.runtime = runtime;
        launch.resources = Resources {
            vcpus: environment.vcpus,
            memory_mib: environment.memory_mib,
            writable_mib: environment.writable_mib,
            gpu,
            ..Resources::default()
        };
        launch
    }

    // The variables of the environment, with the packages' `bin` ahead of the
    // file's `PATH`, or a common one when the file sets none.
    pub(crate) fn variables(&self, lock: &Lock) -> Vec<(String, String)> {
        let mut variables: Vec<(String, String)> = self
            .file
            .environment
            .variables
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let prefix = lock.path_prefix();
        if !prefix.is_empty() {
            let base = self
                .file
                .environment
                .variables
                .get("PATH")
                .map_or(DEFAULT_PATH, String::as_str);
            let path = format!("{}:{base}", prefix.join(":"));
            variables.retain(|(name, _)| name != "PATH");
            variables.push(("PATH".to_owned(), path));
        }
        variables
    }
}

fn read_text(path: &Path, most: u64) -> Result<String> {
    let bytes = read_bounded(fs::File::open(path)?, most)?;
    String::from_utf8(bytes).map_err(|error| {
        Error::invalid(format!("{} is not UTF-8", path.display())).with_source(error)
    })
}

// The instance of who runs `capsid dev`: the signed-in person, or `$USER`.
pub(crate) fn instance_name(whoami: &Whoami) -> String {
    match &whoami.principal {
        Principal::Person { name, .. } => name_for(name),
        _ => name_for(&env::var("USER").unwrap_or_else(|_| "dev".to_owned())),
    }
}

// `dev-` and as much of `person` as a project name can hold, or a digest of a
// name that has no ASCII letter or digit.
fn name_for(person: &str) -> String {
    let label: String = person
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let mut name = format!("{INSTANCE_PREFIX}{}", label.trim_matches('-'));
    // Every character is ASCII by now.
    name.truncate(MAX_INSTANCE_NAME);
    let name = name.trim_end_matches('-');
    if name.len() > INSTANCE_PREFIX.len() {
        return name.to_owned();
    }

    let digest = ContentDigest::of(person.as_bytes());
    format!("{INSTANCE_PREFIX}{}", &digest.hex()[..DIGEST_DIGITS])
}

pub(crate) fn tags(found: &Found, instance: Option<&str>) -> Result<Labels> {
    let mut pairs = vec![(TAG_ENVIRONMENT.to_owned(), found.name().to_owned())];
    if let Some(instance) = instance {
        pairs.push((TAG_INSTANCE.to_owned(), instance.to_owned()));
    }
    Ok(Labels::from_pairs(pairs)?)
}

// One replica of `launch` as a workload of `kind`.
pub(crate) fn workload_spec(
    name: &str,
    kind: Kind,
    job: Option<Settings>,
    launch: Launch,
) -> workload::Spec {
    workload::Spec {
        failover: Default::default(),
        autoscale: None,
        disruption: Default::default(),
        replicas: 1,
        template: Template {
            name: name.to_owned(),
            kind,
            tcp: Default::default(),
            job,
            update: Default::default(),
            volumes: BTreeMap::new(),
            ordering: Default::default(),
            actions: BTreeMap::new(),
            launch,
            seed: None,
            sleep_after_ms: None,
            standby: None,
            standby_every_ms: None,
        },
    }
}

// `path` is relative and stays inside the tree: no `.`, `..`, or root.
pub(crate) fn tree_path(path: &str, what: &str) -> Result<()> {
    let parsed = Path::new(path);
    if path.is_empty()
        || parsed.is_absolute()
        || parsed
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(Error::invalid(format!(
            "{what} is a path of the tree relative to its root, such as renders/"
        )));
    }
    Ok(())
}

// Where the CLI keeps what it can make again, or none when the user has no home.
pub(crate) fn cache_directory() -> Option<PathBuf> {
    let cache = env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))?;
    Some(cache.join("capsid"))
}

// `value` in single quotes for the shell.
pub(crate) fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_tree_path_is_relative_and_stays_inside() {
        assert!(tree_path("renders/", "--out").is_ok());
        assert!(tree_path("out/frames", "--out").is_ok());
        for path in ["", "/tmp", "../up", "a/../b", "./renders"] {
            assert!(tree_path(path, "--out").is_err(), "{path}");
        }
    }

    #[test]
    fn test_an_instance_is_named_after_any_person() {
        assert_eq!(name_for("Ana Test"), "dev-ana-test");
        assert_eq!(name_for("ana@example.com"), "dev-ana-example-com");
        let digest = name_for("李雷");
        assert_eq!(digest.len(), INSTANCE_PREFIX.len() + DIGEST_DIGITS);
        assert_ne!(digest, name_for("韩梅梅"));
        let long = name_for(&"ab.".repeat(40));
        assert!(
            long.len() <= MAX_INSTANCE_NAME && !long.ends_with('-'),
            "{long}"
        );
    }

    #[test]
    fn test_quote_closes_and_reopens_around_a_single_quote() {
        assert_eq!(quote("/work"), "'/work'");
        assert_eq!(quote("it's"), r"'it'\''s'");
    }
}
