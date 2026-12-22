use std::{
    env, fs,
    num::NonZeroU32,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command, ExitCode, Stdio},
    time::{Duration, Instant},
};

use capsid_client::Client;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Name, RequestId, Runtime,
    api::{Health, route},
    profile::{PolicyUpdate, Profile, ProfileUpdate},
    project::{CreateRequest, Inspection, PortRange, Project},
};
use rustix::process::{Pid, Signal, kill_process};
use tokio::{
    signal::unix::{Signal as Interrupts, SignalKind, signal},
    time,
};

use crate::{
    exit,
    image::{self, PREPARATION_TIMEOUT},
    instance::{
        Change, change,
        create::{self, RunArgs},
    },
    output::Output,
};

// The project and profile a local daemon runs everything in; the `default`
// project keeps its built-in profile, which never lists the host runtime.
const PROJECT: &str = "local";

const PROFILE: &str = "local";

// The runtimes a local daemon offers; Docker would need a socket of its own.
const RUNTIMES: [Runtime; 3] = [Runtime::Firecracker, Runtime::Gvisor, Runtime::Host];

const STATE_VARIABLE: &str = "CAPSID_LOCAL_STATE";

const SOCKET: &str = "sock";

const DAEMON_LOG: &str = "daemon.log";

const START_TIMEOUT: Duration = Duration::from_secs(90);

const STOP_TIMEOUT: Duration = Duration::from_secs(30);

const POLL: Duration = Duration::from_millis(200);

// Runs an image on this machine, in a Firecracker VM unless the run asks for
// another runtime. A daemon of its own serves the run from a state directory
// in the user's home, which keeps pulled and imported images between runs, and
// stops when the run ends.
pub(crate) async fn run(mut args: RunArgs, output: Output) -> Result<ExitCode> {
    let runtime = *args.runtime.get_or_insert(Runtime::Firecracker);
    if !RUNTIMES.contains(&runtime) {
        return Err(Error::invalid(format!(
            "--local runs firecracker, gvisor, or host, not {runtime}"
        )));
    }

    args.egress.get_or_insert(EgressPolicy::Public);
    args.auto_remove = !args.keep;
    let name = match &args.name {
        Some(name) => name.clone(),
        None => Name::create(format!("local-{}", RequestId::new()))?,
    };
    args.name = Some(name.clone());
    let assets = args.guest_assets.take().ok_or_else(|| {
        Error::invalid(
            "--local needs the guest asset bundle: set --guest-assets or CAPSID_GUEST_ASSETS",
        )
    })?;
    let state = state_directory()?;
    files::private_directory(&state)?;
    // The daemon is in a process group of its own, so a Ctrl-C reaches only
    // this process; listening before it starts keeps one from ending this
    // process and leaving the daemon behind.
    let mut interrupts = signal(SignalKind::interrupt())?;
    let daemon = Daemon::start(&state, &assets).await?;
    let result = serve(&daemon, args, &name, &mut interrupts, output).await;
    let stopped = daemon.stop().await;
    let code = result?;
    stopped?;
    Ok(code)
}

// Starts the local daemon, does `work` with a client of its project, and
// stops the daemon, for commands other than `run` that work locally.
pub(crate) async fn with_daemon(
    assets: &Path,
    work: impl AsyncFnOnce(&Client) -> Result<ExitCode>,
) -> Result<ExitCode> {
    let state = state_directory()?;
    files::private_directory(&state)?;
    // As in `run`: the daemon is in a process group of its own, so a Ctrl-C
    // reaches only this process; listening before it starts keeps one from
    // ending this process and leaving the daemon behind.
    let mut interrupts = signal(SignalKind::interrupt())?;
    let daemon = Daemon::start(&state, assets).await?;
    let work = async {
        let admin = daemon.client();
        prepare_project(&admin).await?;
        work(&admin.in_project(Some(PROJECT.to_owned()))).await
    };
    let result = tokio::select! {
        result = work => result,
        () = given_up(&mut interrupts) => Ok(ExitCode::from(exit::INTERRUPTED)),
    };
    let stopped = daemon.stop().await;
    let code = result?;
    stopped?;
    Ok(code)
}

// The work ends itself at the first Ctrl-C, such as by stopping its instance;
// a second one gives up on it.
async fn given_up(interrupts: &mut Interrupts) {
    interrupts.recv().await;
    interrupts.recv().await;
}

async fn serve(
    daemon: &Daemon,
    mut args: RunArgs,
    name: &Name,
    interrupts: &mut Interrupts,
    output: Output,
) -> Result<ExitCode> {
    let admin = daemon.client();
    prepare_project(&admin).await?;
    let client = admin.in_project(Some(PROJECT.to_owned()));
    if let Some(layout) = args.layout.take() {
        let image = args.image.clone();
        let import = image::Import {
            request_id: RequestId::new(),
            archive: layout,
            name: image,
            reference: None,
            runtime: args.runtime.unwrap_or(Runtime::Firecracker),
            timeout: PREPARATION_TIMEOUT,
        };
        image::import(&client, import, output).await?;
    }

    let keep = args.keep;
    let (result, interrupted) = tokio::select! {
        result = create::run(args, &client, output) => (result, false),
        () = given_up(interrupts) => (Ok(ExitCode::from(exit::INTERRUPTED)), true),
    };
    // An interrupted or failed run may leave the instance behind; the daemon
    // is about to stop, so stop it and, without --keep, remove it. This is
    // best effort and quiet: the run's own result is what gets reported.
    if interrupted || result.is_err() {
        let changes = if keep {
            &[Change::Stop][..]
        } else {
            &[Change::Stop, Change::Remove][..]
        };
        for &cleanup in changes {
            let quiet = Output { json: true };
            let _ = change(&client, name, cleanup, RequestId::new(), None, quiet).await;
        }
    }
    result
}

// A profile that allows the local runtimes and every host port, and a project
// that uses it; both stay for the next run.
async fn prepare_project(client: &Client) -> Result<()> {
    let update = ProfileUpdate {
        limits: Default::default(),
        policy: PolicyUpdate {
            runtimes: Some(RUNTIMES.into()),
            host_ports: Some(Some(PortRange {
                first: 1,
                last: u16::MAX,
            })),
            public_bind: Some(true),
            ..PolicyUpdate::default()
        },
        defaults: Vec::new(),
    };
    let _: Profile = client.post(&route::profile(PROFILE), &update).await?;
    let existing: Option<Inspection> = client.find(&route::project(PROJECT)).await?;
    if existing.is_none() {
        let request = CreateRequest {
            request_id: RequestId::new(),
            path: PROJECT.to_owned(),
            kind: None,
            profile: Some(Name::built_in(PROFILE)),
            labels: Default::default(),
        };
        let _: Project = client.post(route::PROJECTS, &request).await?;
    }
    Ok(())
}

// `$CAPSID_LOCAL_STATE`, or `capsid` under the user's state directory. Guest
// channel sockets live below it, so it has to stay short.
fn state_directory() -> Result<PathBuf> {
    if let Some(path) = env::var_os(STATE_VARIABLE) {
        return Ok(PathBuf::from(path));
    }

    let base = match env::var_os("XDG_STATE_HOME") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(
            env::var_os("HOME")
                .ok_or_else(|| Error::invalid("--local needs HOME or CAPSID_LOCAL_STATE"))?,
        )
        .join(".local/state"),
    };
    fs::create_dir_all(&base)?;
    Ok(base.join("capsid"))
}

struct Daemon {
    child: Child,
    socket: PathBuf,
    pid: NonZeroU32,
}

impl Daemon {
    async fn start(state: &Path, assets: &Path) -> Result<Self> {
        let socket = state.join(SOCKET);
        if Client::new(socket.clone())
            .get::<Health>(route::HEALTH)
            .await
            .is_ok()
        {
            return Err(Error::busy(format!(
                "another local run is using {}; wait for it, or set {STATE_VARIABLE} to another directory",
                state.display()
            )));
        }

        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(state.join(DAEMON_LOG))?;
        let child = Command::new(capsid_task::executable()?)
            .arg("--socket")
            .arg(&socket)
            .arg("daemon")
            .arg("--state-dir")
            .arg(state)
            .arg("--allow-host-runtime")
            .arg("--guest-assets")
            .arg(assets)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            // A terminal's Ctrl-C reaches only the run, which then stops
            // the instance before it stops the daemon.
            .process_group(0)
            .spawn()?;
        let pid = NonZeroU32::new(child.id())
            .ok_or_else(|| Error::internal("the local daemon has no process ID"))?;
        let mut daemon = Self { child, socket, pid };
        daemon.ready(state).await?;
        Ok(daemon)
    }

    fn client(&self) -> Client {
        Client::for_local_process(self.socket.clone(), self.pid)
    }

    async fn ready(&mut self, state: &Path) -> Result<()> {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Err(Error::internal(format!(
                    "the local daemon exited ({status}); see {}",
                    state.join(DAEMON_LOG).display()
                )));
            }

            if self.client().get::<Health>(route::HEALTH).await.is_ok() {
                return Ok(());
            }

            if started.elapsed() > START_TIMEOUT {
                let _ = self.child.kill();
                return Err(Error::timed_out(format!(
                    "the local daemon did not start; see {}",
                    state.join(DAEMON_LOG).display()
                )));
            }

            time::sleep(POLL).await;
        }
    }

    async fn stop(mut self) -> Result<()> {
        kill_process(Pid::from_child(&self.child), Signal::TERM)?;
        let started = Instant::now();
        while self.child.try_wait()?.is_none() {
            if started.elapsed() > STOP_TIMEOUT {
                self.child.kill()?;
                self.child.wait()?;
                break;
            }

            time::sleep(POLL).await;
        }
        Ok(())
    }
}
