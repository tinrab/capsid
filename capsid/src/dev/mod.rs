mod build;
mod instance;
mod lock;
mod nix;
mod push;
mod run;
mod snapshot;

use std::{
    env, fs,
    io::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Runtime,
    access::{Principal, Whoami},
    api::route,
    cluster::Labels,
    dev::{FILE, File, LOCK, Lock, MAX_FILE_BYTES, MAX_LOCK_BYTES},
};
use clap::Subcommand;

use crate::output::Output;

// The tags every sandbox, job, and service of `capsid dev` carries.
pub(crate) const TAG_ENVIRONMENT: &str = "dev.environment";

pub(crate) const TAG_PERSON: &str = "dev.person";

const TAG_INSTANCE: &str = "dev.instance";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Pin the base image and the closure of the packages in capsid.lock; runs Nix in a sandbox to name the store paths"
    )]
    Lock,

    #[command(
        about = "Build the environment's image if this project and those above it lack it, and print its name"
    )]
    Build,

    #[command(about = "Run a command on a snapshot of the working tree, once or once per input")]
    Run(run::RunArgs),

    #[command(
        about = "Start an instance of the environment: a child project with the file's services and a box with /work"
    )]
    Up(instance::UpArgs),

    #[command(about = "Stop an instance's box and services; --purge removes its project")]
    Down(instance::DownArgs),

    #[command(about = "The instances below the current project")]
    Ls,

    #[command(about = "Push the working tree to an instance's box, then run a command there")]
    Exec(instance::ExecArgs),

    #[command(about = "A shell in an instance's box, after a push")]
    Shell(instance::InstanceArgs),

    #[command(about = "Push the working tree to an instance's box; --watch keeps pushing")]
    Sync(instance::SyncArgs),

    #[command(about = "Copy a path from an instance's box into the working tree")]
    Pull(instance::PullArgs),

    #[command(about = "The box's changes to tracked files, as a patch")]
    Diff(instance::InstanceArgs),

    #[command(about = "Forward ports of an instance's box to this machine's loopback")]
    Forward(instance::ForwardArgs),
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    let found = Found::load()?;
    match command {
        Command::Lock => lock::lock(client, &found, output).await,
        Command::Build => {
            let lock = found.lock()?;
            let runtime = found.runtime(false);
            let image = build::build(client, &found, &lock, runtime, output).await?;
            output.show(&image, |out| writeln!(out, "{image}"))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Run(args) => run::run(client, &found, args, output).await,
        Command::Up(args) => instance::up(client, &found, args, output).await,
        Command::Down(args) => instance::down(client, &found, args, output).await,
        Command::Ls => instance::list(client, output).await,
        Command::Exec(args) => instance::exec(client, &found, args, output).await,
        Command::Shell(selected) => instance::shell(client, &found, selected, output).await,
        Command::Sync(args) => instance::sync(client, &found, args, output).await,
        Command::Pull(args) => instance::pull(client, &found, args, output).await,
        Command::Diff(selected) => instance::diff(client, &found, selected, output).await,
        Command::Forward(args) => instance::forward(client, &found, args, output).await,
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
        let text = read_bounded(&path, MAX_FILE_BYTES)?;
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

        let lock = Lock::parse(&path, &read_bounded(&path, MAX_LOCK_BYTES)?)?;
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
    pub(crate) fn sources(&self) -> String {
        format!("dev-src-{}", self.name())
    }

    // The dataset that runs write their outputs to.
    pub(crate) fn outputs(&self) -> String {
        format!("dev-out-{}", self.name())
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

// The `PATH` of most images, which the packages' directories go ahead of.
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

fn read_bounded(path: &Path, most: u64) -> Result<String> {
    let metadata = fs::metadata(path)?;
    if metadata.len() > most {
        return Err(Error::invalid(format!(
            "{} is larger than {most} bytes",
            path.display()
        )));
    }
    Ok(fs::read_to_string(path)?)
}

// Who runs `capsid dev`: the signed-in person, or `$USER`.
pub(crate) async fn person(client: &Client) -> Result<String> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let name = match whoami.principal {
        Principal::Person { name, .. } => name,
        _ => env::var("USER").unwrap_or_else(|_| "dev".to_owned()),
    };
    let label: String = name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    Ok(label.trim_matches('-').to_owned())
}

pub(crate) fn tags(found: &Found, person: &str, instance: Option<&str>) -> Result<Labels> {
    let mut pairs = vec![
        (TAG_ENVIRONMENT.to_owned(), found.name().to_owned()),
        (TAG_PERSON.to_owned(), person.to_owned()),
    ];
    if let Some(instance) = instance {
        pairs.push((TAG_INSTANCE.to_owned(), instance.to_owned()));
    }
    Ok(Labels::from_pairs(pairs)?)
}
