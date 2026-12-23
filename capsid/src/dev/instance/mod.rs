pub(crate) mod commands;
mod network;
pub(crate) mod prebuild;

use std::{collections::BTreeMap, io::Write as _, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{ErrorReport as _, millis, named_enum};
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, EgressPolicy, Instance, Launch, Name, RequestId, Runtime, Selector,
    access::Whoami,
    api::{ALL_PROJECTS, route},
    cluster::Labels,
    dataset::{Dataset, Mount, Pinned, Selected, ShareRequest},
    dev::{BOX, Lock},
    gpu,
    project::{
        CreateRequest as ProjectRequest, Inspection as ProjectInspection, Project,
        RemoveRequest as ProjectRemoval,
    },
    volume::Claim,
    workload::{
        DeployRequest, Inspection as WorkloadInspection, Kind, RemoveRequest, Spec, Workload,
    },
};
use capsid_protocol::lifecycle::{Command, InitStep};
use clap::Args;
use serde::Serialize;

use crate::{
    cli::{ConfirmArgs, WaitArgs},
    dev::{
        Found, TAG_ENVIRONMENT, build,
        instance::{network::Wiring, prebuild::Seed},
        instance_name, preview,
        push::{GIT_DIRECTORY, VERSION_FILE, git, version_mark},
        quote, snapshot, tags, workload_spec,
    },
    instance::shell,
    output::{Output, Table, or_dash},
    project::{PURGE_TIMEOUT, purged},
    workload::follow,
};

// Where the box sees the snapshot it starts from, to copy into `/work`.
const SNAPSHOT_TARGET: &str = "/mnt/dev-snapshot";

// What the progress of `capsid dev up` starts with.
const UP: &str = "up";

const SETUP_TIMEOUT: Duration = Duration::from_mins(30);

#[derive(Args)]
pub(crate) struct InstanceArgs {
    #[arg(
        long,
        short,
        help = "The instance, a project below the current one, such as dev-ana or dev-ana/fork-2; dev-PERSON by default"
    )]
    pub(crate) instance: Option<String>,
}

#[derive(Args)]
pub(crate) struct UpArgs {
    #[arg(help = "The instance's name; dev-PERSON by default")]
    name: Option<Name>,

    #[arg(long, help = "GPUs for the box, such as any or h100-80gb:1")]
    gpu: Option<gpu::Request>,
}

#[derive(Args)]
pub(crate) struct DownArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(
        long,
        help = "Remove the instance's project, with its volumes, which needs --yes"
    )]
    purge: bool,

    #[command(flatten)]
    confirm: ConfirmArgs,

    #[command(flatten)]
    wait: WaitArgs,
}

// An instance: a project below the current one, `parent`.
pub(crate) struct Target {
    name: Name,

    parent: String,

    path: String,

    client: Client,
}

async fn target(client: &Client, name: Option<String>) -> Result<Target> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let relative = name.unwrap_or_else(|| instance_name(&whoami));
    let parent = whoami.project.ok_or_else(no_project)?;
    // A fork's path continues below its instance, one name at a time.
    let names = relative
        .split('/')
        .map(|name| Ok(name.parse::<Name>()?))
        .collect::<Result<Vec<_>>>()?;
    let name = names
        .last()
        .cloned()
        .ok_or_else(|| Error::invalid("an instance needs a name"))?;
    let path = format!("{parent}/{relative}");
    let instance = client.clone().in_project(Some(path.clone()));
    Ok(Target {
        name,
        parent,
        path,
        client: instance,
    })
}

// A client of the instance `name`, whose project is created on first use.
pub(crate) async fn enter(client: &Client, found: &Found, name: Option<String>) -> Result<Client> {
    let target = target(client, name).await?;
    ensure_project(client, found, &target).await?;
    Ok(target.client)
}

fn no_project() -> Error {
    Error::precondition_failed("select the project that instances go below, with --project")
}

#[derive(Serialize)]
struct Up {
    instance: String,

    image: String,

    snapshot: u32,

    services: Vec<String>,

    urls: Vec<String>,
}

// Creates the instance's project if it is missing, then its network, its
// services, and the box. Again, it deploys what changed and leaves `/work`.
// The image, the snapshots, and everything else it writes go to the
// instance's project.
pub(crate) async fn up(
    client: &Client,
    found: &Found,
    args: UpArgs,
    output: Output,
) -> Result<ExitCode> {
    let lock = found.lock()?;
    let target = target(client, args.name.map(|name| name.to_string())).await?;
    ensure_project(client, found, &target).await?;
    let runtime = found.runtime(args.gpu.is_some());
    let image = build::build(&target.client, found, &lock, runtime, output).await?;
    let version = snapshot::take(&target.client, found, output).await?;
    // Forks below mount the instance's snapshots.
    share_sources(&target.client, found).await?;

    let wiring = Wiring::ensure(&target.client, found).await?;
    let tagged = tags(found, Some(target.name.as_str()))?;
    let services = deploy_services(found, &target, wiring.as_ref(), &tagged, output).await?;
    let boxed = Boxed {
        found,
        lock: &lock,
        image,
        runtime,
        gpu: args.gpu,
    };
    // The box starts from a prebuild with the snapshot of the current project
    // that it took, and the push below brings the tree up to date.
    let seed = prebuild::seed(client, &target, &boxed, output).await?;
    deploy_box(
        &target,
        &boxed,
        wiring.as_ref(),
        tagged,
        version.number,
        seed.as_ref(),
        output,
    )
    .await?;
    if seed.is_some() {
        commands::push_to_box(&target, found, output).await?;
    }

    let urls = preview::put(&target.client, UP, &found.file.dev.forward, output).await?;
    let up = Up {
        instance: target.path,
        image: boxed.image,
        snapshot: version.number,
        services,
        urls,
    };
    output.show(&up, |out| {
        writeln!(out, "{}", up.instance)?;
        up.urls.iter().try_for_each(|url| writeln!(out, "{url}"))
    })?;
    Ok(ExitCode::SUCCESS)
}

// Lets the projects below mount the snapshots of the working tree.
async fn share_sources(client: &Client, found: &Found) -> Result<()> {
    let path = route::dataset_share(&found.sources()?);
    let _: Dataset = client.post(&path, &ShareRequest { shared: true }).await?;
    Ok(())
}

async fn deploy_services(
    found: &Found,
    target: &Target,
    wiring: Option<&Wiring>,
    tagged: &Labels,
    output: Output,
) -> Result<Vec<String>> {
    let mut services = Vec::new();
    for name in found.file.services.keys() {
        let mut spec = found.file.service(name)?;
        spec.template.launch.tags = tagged.clone();
        if let Some(wiring) = wiring {
            spec.template.launch.private_network = Some(wiring.of_service(name.as_str())?);
        }

        if !found.file.stays_awake(name) {
            let_sleep(found, &mut spec, output);
        }

        keep_standby(found, &mut spec, output);
        deploy_awake(&target.client, UP, spec, output).await?;
        services.push(name.to_string());
    }
    Ok(services)
}

// Deploys the box, which starts from `seed`, or from the instance's snapshot
// `version` without one.
async fn deploy_box(
    target: &Target,
    boxed: &Boxed<'_>,
    wiring: Option<&Wiring>,
    tagged: Labels,
    version: u32,
    seed: Option<&Seed>,
    output: Output,
) -> Result<()> {
    let found = boxed.found;
    let start = match seed {
        Some(seed) => Start {
            project: &target.parent,
            version: seed.version,
            pinned: Some(seed.sources.clone()),
        },
        None => Start {
            project: &target.path,
            version,
            pinned: None,
        },
    };
    let mut launch = boxed.launch(start)?;
    launch.tags = tagged;
    launch.private_network = wiring.map(Wiring::of_box).transpose()?;
    let mut spec = box_spec(BOX, found, launch)?;
    spec.template.seed = seed.map(|seed| seed.checkpoint.id.to_string());
    let_sleep(found, &mut spec, output);
    keep_standby(found, &mut spec, output);
    deploy_awake(&target.client, UP, spec, output).await
}

// What a box runs, whatever snapshot it starts from.
pub(crate) struct Boxed<'a> {
    found: &'a Found,

    lock: &'a Lock,

    image: String,

    runtime: Runtime,

    gpu: Option<gpu::Request>,
}

impl Boxed<'_> {
    // The launch from the environment, before the instance's tags and network.
    fn launch(&self, start: Start<'_>) -> Result<Launch> {
        let found = self.found;
        let root = &found.file.environment.working_directory;
        let mut launch = found.launch(
            self.image.clone(),
            self.lock,
            self.runtime,
            self.gpu.clone(),
        );
        shell::idle(&mut launch);
        launch.egress = EgressPolicy::Public;
        launch.exposed_ports.clone_from(&found.file.dev.forward);
        launch.datasets = vec![Mount {
            dataset: found.sources()?.as_str().parse()?,
            version: Selected::Version(start.version),
            target: SNAPSHOT_TARGET.to_owned(),
            writable: false,
            pinned: start.pinned,
        }];
        let setup = first_start(root, start.project, start.version, &found.file.dev.prebuild);
        launch.init = vec![InitStep {
            name: "work".to_owned(),
            command: Command::new(shell::script(setup)),
            timeout_ms: Some(millis(SETUP_TIMEOUT)),
        }];
        Ok(launch)
    }
}

// The snapshot a box starts from: a version of the sources dataset of the
// project at `project`, which is pinned when the box is in another project.
struct Start<'a> {
    project: &'a str,

    version: u32,

    pinned: Option<Pinned>,
}

// A box workload: the launch with a volume for the working directory.
fn box_spec(name: &str, found: &Found, launch: Launch) -> Result<Spec> {
    let environment = &found.file.environment;
    let mut spec = workload_spec(name.parse()?, Kind::Service, None, launch);
    spec.template.volumes = BTreeMap::from([(
        "work".parse()?,
        Claim {
            size_mib: u64::from(environment.writable_mib),
            path: environment.working_directory.clone(),
            uid: 0,
            gid: 0,
            backups: None,
        },
    )]);
    Ok(spec)
}

// The box's first start copies the snapshot into `/work`, runs the prebuild
// commands there, and records it as the first push; a restart finds the
// version file and leaves `/work` alone.
fn first_start(root: &str, project: &str, version: u32, prebuild: &[String]) -> String {
    let git = git(root);
    let mark = quote(&version_mark(project, version));
    let message = quote(&format!("snapshot {version} of {project}"));
    let tree = quote(root);
    let git_directory = quote(&format!("{root}/{GIT_DIRECTORY}"));
    let version_file = quote(&format!("{root}/{VERSION_FILE}"));
    let snapshot = quote(&format!("{SNAPSHOT_TARGET}/."));
    let commands = prebuild.join("\n");
    format!(
        "[ -e {version_file} ] && exit 0\n\
         cp -a {snapshot} {tree}/\n\
         cd {tree}\n\
         if command -v git >/dev/null; then\n\
         {git} init -q\n\
         printf '/{GIT_DIRECTORY}\\n/{VERSION_FILE}*\\n' > {git_directory}/info/exclude\n\
         {git} add -A -f -- . ':(exclude){GIT_DIRECTORY}'\n\
         {git} commit -q --allow-empty -m {message}\n\
         fi\n\
         {commands}\n\
         echo {mark} > {version_file}\n"
    )
}

// `verb` is the command that deploys, for its progress.
async fn deploy(client: &Client, verb: &str, spec: Spec, output: Output) -> Result<()> {
    output.progress(format_args!("{verb}: deploying {}", spec.template.name));
    let request = DeployRequest {
        request_id: RequestId::new(),
        spec,
        expect: None,
    };
    let inspection: WorkloadInspection = client.post(route::WORKLOADS, &request).await?;
    follow::service(client, inspection, follow::SETTLE_TIMEOUT).await?;
    Ok(())
}

// Sets the file's idle time, or says why the sandbox stays awake.
fn let_sleep(found: &Found, spec: &mut Spec, output: Output) {
    let name = spec.template.name.clone();
    if let Err(error) = found.file.dev.let_sleep(spec) {
        output.progress(format_args!(
            "{UP}: {name} stays awake when idle: {}",
            error.report()
        ));
    }
}

// Gives it the file's standby, or says why it has none.
fn keep_standby(found: &Found, spec: &mut Spec, output: Output) {
    let name = spec.template.name.clone();
    if let Err(error) = found.file.dev.keep_standby(spec) {
        output.progress(format_args!(
            "{UP}: {name} has no standby: {}",
            error.report()
        ));
    }
}

// Deploys `spec`, and wakes its replica if it sleeps with nothing to change.
async fn deploy_awake(client: &Client, verb: &str, spec: Spec, output: Output) -> Result<()> {
    let name: Selector = spec.template.name.as_str().parse()?;
    deploy(client, verb, spec, output).await?;
    awake_replica(client, &name).await?;
    Ok(())
}

// The replica of a workload, which wakes first if it sleeps; None for one
// without a replica.
async fn awake_replica(client: &Client, name: &Selector) -> Result<Option<Instance>> {
    let inspection: WorkloadInspection = client.get(&route::workload(name)).await?;
    let found = inspection
        .replicas
        .into_iter()
        .find_map(|replica| replica.instance);
    let Some(instance) = found else {
        return Ok(None);
    };
    let id: Selector = instance.id.to_string().parse()?;
    Ok(Some(client.post_empty(&route::instance_wake(&id)).await?))
}

async fn ensure_project(client: &Client, found: &Found, target: &Target) -> Result<()> {
    let path = route::project(route::project_target(&target.path));
    if client.find::<ProjectInspection>(&path).await?.is_none() {
        let request = ProjectRequest {
            request_id: RequestId::new(),
            path: target.path.clone(),
            kind: None,
            profile: None,
            labels: tags(found, None)?,
        };
        let _: Project = client.post(route::PROJECTS, &request).await?;
    }
    Ok(())
}

#[derive(Serialize)]
struct Down {
    instance: String,

    purged: bool,
}

// Removes the box and the services, those that the file no longer names too,
// keeping the project and its volumes; with `--purge`, removes the project.
pub(crate) async fn down(client: &Client, args: DownArgs, output: Output) -> Result<ExitCode> {
    if args.purge {
        args.confirm
            .require("the instance's project and everything in it")?;
    }

    let target = target(client, args.selected.instance).await?;
    if args.purge {
        purge(client, &target, args.wait.or(PURGE_TIMEOUT), output).await?;
    } else {
        remove_workloads(&target, args.wait.or(follow::SETTLE_TIMEOUT)).await?;
    }

    let down = Down {
        instance: target.path,
        purged: args.purge,
    };
    output.show(&down, |out| {
        let state = if down.purged { "removed" } else { "stopped" };
        writeln!(out, "{} {state}", down.instance)
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn purge(
    client: &Client,
    target: &Target,
    wait: Option<Duration>,
    output: Output,
) -> Result<()> {
    let request = ProjectRemoval {
        request_id: RequestId::new(),
        purge: true,
    };
    let path = route::project_remove(route::project_target(&target.path));
    let project: Project = client.post(&path, &request).await?;
    if let Some(timeout) = wait {
        purged(client, &project, timeout, output).await?;
    }
    Ok(())
}

async fn remove_workloads(target: &Target, wait: Option<Duration>) -> Result<()> {
    preview::remove_except(&target.client, &[]).await?;
    let workloads: Vec<Workload> = target.client.list(route::WORKLOADS).await?;
    for workload in workloads {
        let request = RemoveRequest {
            request_id: RequestId::new(),
            volumes: false,
        };
        let inspection: WorkloadInspection = target
            .client
            .post(&route::workload_remove(workload.id), &request)
            .await?;
        if let Some(timeout) = wait {
            follow::removal(&target.client, inspection, timeout).await?;
        }
    }
    Ok(())
}

named_enum! {
    // What an instance's box and services do, taken together.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    enum Activity {
        Running = "running",
        Sleeping = "sleeping",
        Stopped = "stopped",
    }
}

impl Activity {
    // An instance runs while anything in it does, and sleeps once the last of
    // it has fallen asleep.
    fn of<'a>(sandboxes: impl Iterator<Item = &'a Instance>) -> Self {
        let mut activity = Self::Stopped;
        for sandbox in sandboxes {
            if sandbox.desired == DesiredState::Running {
                return Self::Running;
            }

            if sandbox.asleep() {
                activity = Self::Sleeping;
            }
        }
        activity
    }
}

#[derive(Serialize)]
struct Listed<'a> {
    #[serde(flatten)]
    project: &'a Project,

    state: Activity,
}

// The instances below the current project.
pub(crate) async fn list(client: &Client, output: Output) -> Result<ExitCode> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let parent = whoami.project.ok_or_else(no_project)?;
    let projects: Vec<Project> = client.get(route::PROJECTS).await?;
    // Forks are listed by their path below the current project, under their
    // instance.
    let above = format!("{parent}/");
    let every = client.clone().in_project(Some(ALL_PROJECTS.to_owned()));
    let sandboxes: Vec<Instance> = every.list(route::INSTANCES).await?;
    let instances: Vec<Listed<'_>> = projects
        .iter()
        .filter(|project| {
            project.labels.get(TAG_ENVIRONMENT).is_some() && project.path.starts_with(&above)
        })
        .map(|project| Listed {
            project,
            state: Activity::of(
                sandboxes
                    .iter()
                    .filter(|sandbox| sandbox.project == project.id),
            ),
        })
        .collect();
    let mut table = Table::new("NAME\tSTATE\tENVIRONMENT\tCREATOR\tCREATED");
    for Listed { project, state } in &instances {
        table.row(format_args!(
            "{}\t{state}\t{}\t{}\t{}",
            project.path.strip_prefix(&above).unwrap_or(&project.path),
            or_dash(project.labels.get(TAG_ENVIRONMENT)),
            or_dash(project.created_by.as_ref()),
            project.created_at
        ));
    }

    output.table(&instances, table)?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use std::{fs, process::Command};

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_the_first_start_commits_all_of_the_snapshot_and_nothing_else() -> Result {
        let directory = tempfile::tempdir()?;
        let (snapshot, tree) = (directory.path().join("s"), directory.path().join("w"));
        fs::create_dir(&snapshot)?;
        fs::create_dir(&tree)?;
        fs::write(snapshot.join(".gitignore"), "*.log\n")?;
        fs::write(snapshot.join("kept.log"), "kept")?;
        let root = tree.to_str().ok_or("the path is not UTF-8")?;
        let prebuild = ["echo built > built.txt".to_owned()];
        let script = first_start(root, "acme/dev", 3, &prebuild)
            .replace(SNAPSHOT_TARGET, snapshot.to_str().ok_or("not UTF-8")?);
        for _ in 0..2 {
            let output = Command::new("/bin/sh").args(["-ec", &script]).output()?;
            assert!(output.status.success(), "{output:?}");
        }

        let output = Command::new("/bin/sh")
            .args(["-ec", &format!("{} ls-files", git(root))])
            .output()?;
        assert_eq!(String::from_utf8(output.stdout)?, ".gitignore\nkept.log\n");
        assert_eq!(fs::read_to_string(tree.join(VERSION_FILE))?, "acme/dev:3\n");
        assert!(tree.join("built.txt").is_file());
        Ok(())
    }
}
