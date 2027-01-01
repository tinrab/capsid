// The program of a simulated sandbox, as the simulator sees it.

use std::{
    env,
    fs::{File, OpenOptions},
    io::{self, Write as _},
    num::NonZeroU16,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::Arc,
    time::Duration,
};

use capsid_core::{ErrorReport as _, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::atomic_json;
use capsid_model::AttemptId;
use capsid_protocol::ExitOutcome;
use rustix::process::Signal;
use tokio::{
    io::{AsyncBufReadExt as _, AsyncRead, AsyncWriteExt as _, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{Notify, mpsc, watch},
    time::{self, Instant},
};
use tokio_util::task::TaskTracker;

use crate::{
    network::Ports,
    program::{COMMAND, Launch, Order, SIGNAL_CODE},
};

// How often a program is asked whether it listens at its port.
const READY_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Starting,

    Ready,

    // Of a sandbox without a program that was told to stop, there is nothing to
    // say.
    Ended(Option<ExitOutcome>),
}

pub(crate) enum Told {
    // It has this long before it is killed.
    Stop(Duration),

    Pause(bool),

    Kill,
}

// What the programs of all workers share.
#[derive(Clone)]
pub(crate) struct Shared {
    pub(crate) ports: Ports,

    // The directory of what they print, which is shown without one.
    pub(crate) logs: Option<PathBuf>,

    // Runs until every program has ended and said its last line.
    pub(crate) tasks: TaskTracker,
}

// A program that runs, and is killed with this value.
pub(crate) struct Process {
    told: mpsc::UnboundedSender<Told>,

    state: watch::Receiver<State>,
}

impl Process {
    // Starts the program that `launch` describes, which `file` is written for.
    // It's ready once it listens at `port`, and at once without one.
    pub(crate) fn start(
        name: &str,
        file: &Path,
        launch: &Launch,
        port: Option<NonZeroU16>,
        shared: &Shared,
        changed: Arc<Notify>,
    ) -> Result<Self> {
        atomic_json(file, launch)?;
        let printed = || match &shared.logs {
            Some(logs) => Printed::kept(&logs.join(format!("{name}.log"))),
            None => Ok(Printed::Shown(name.to_owned())),
        };
        let mut child = Command::new(env::current_exe()?)
            .arg(COMMAND)
            .arg(file)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let orders = child
            .stdin
            .take()
            .ok_or_else(|| Error::internal("a simulated sandbox has no input"))?;
        if let Some(output) = child.stdout.take() {
            shared.tasks.spawn(show(printed()?, output));
        }

        if let Some(errors) = child.stderr.take() {
            shared.tasks.spawn(show(printed()?, errors));
        }

        let starting = if port.is_some() {
            State::Starting
        } else {
            State::Ready
        };
        let (state, states) = watch::channel(starting);
        let (told, listens) = mpsc::unbounded_channel();
        let watched = Watched {
            attempt: launch.attempt,
            child,
            orders,
            port,
            ports: shared.ports.clone(),
            told: listens,
            state,
            changed,
        };
        shared.tasks.spawn(watched.run());
        Ok(Self {
            told,
            state: states,
        })
    }

    pub(crate) fn state(&self) -> State {
        *self.state.borrow()
    }

    pub(crate) fn tell(&self, told: Told) {
        // One that ended hears nothing.
        let _ = self.told.send(told);
    }
}

struct Watched {
    attempt: AttemptId,

    child: Child,

    orders: ChildStdin,

    port: Option<NonZeroU16>,

    ports: Ports,

    told: mpsc::UnboundedReceiver<Told>,

    state: watch::Sender<State>,

    changed: Arc<Notify>,
}

impl Watched {
    async fn run(mut self) {
        let mut killed_at = None;
        loop {
            let starting = *self.state.borrow() == State::Starting;
            tokio::select! {
                ended = self.child.wait() => {
                    self.turn(State::Ended(ended.ok().map(outcome)));
                    return;
                }
                told = self.told.recv() => match told {
                    // It is told again and again, and a program may take a
                    // second signal for impatience.
                    Some(Told::Stop(grace)) if killed_at.is_none() => {
                        self.order(Order::Stop).await;
                        killed_at = Some(Instant::now() + grace);
                    }
                    Some(Told::Stop(_)) => {}
                    Some(Told::Pause(true)) => self.order(Order::Pause).await,
                    Some(Told::Pause(false)) => self.order(Order::Resume).await,
                    Some(Told::Kill) | None => killed_at = Some(Instant::now()),
                },
                () = time::sleep_until(killed_at.unwrap_or_else(Instant::now)),
                    if killed_at.is_some() =>
                {
                    // One that has ended can't be killed.
                    let _ = self.child.kill().await;
                }
                listens = listens(&self.ports, self.attempt, self.port), if starting => {
                    if listens {
                        self.turn(State::Ready);
                    }
                }
            }
        }
    }

    fn turn(&self, state: State) {
        self.state.send_replace(state);
        self.changed.notify_one();
    }

    async fn order(&mut self, order: Order) {
        if let Err(error) = self.orders.write_all(format!("{order}\n").as_bytes()).await {
            diagnostic::error!("a simulated sandbox hears nothing: {}", error.report());
        }
    }
}

async fn listens(ports: &Ports, attempt: AttemptId, port: Option<NonZeroU16>) -> bool {
    time::sleep(READY_INTERVAL).await;
    match port {
        Some(port) => ports.connect(attempt, port).await.is_ok(),
        None => true,
    }
}

fn outcome(status: ExitStatus) -> ExitOutcome {
    match status.code() {
        Some(code) if code > SIGNAL_CODE => ExitOutcome::Signal(code - SIGNAL_CODE),
        Some(code) => ExitOutcome::Code(code),
        None => ExitOutcome::Signal(Signal::KILL.as_raw()),
    }
}

// Where a program's lines go.
enum Printed {
    // Beside those of the others, each with the program's name.
    Shown(String),

    Kept(File),
}

impl Printed {
    // Every attempt of a replica, and both of its streams, add to one file.
    fn kept(path: &Path) -> Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self::Kept(file))
    }

    fn line(&mut self, line: &str) -> io::Result<()> {
        match self {
            Self::Shown(name) => writeln!(io::stderr(), "{name}: {line}"),
            Self::Kept(file) => file.write_all(format!("{line}\n").as_bytes()),
        }
    }
}

async fn show(mut printed: Printed, output: impl AsyncRead + Unpin) {
    let mut lines = BufReader::new(output).split(b'\n');
    while let Ok(Some(line)) = lines.next_segment().await {
        // Nobody may be left to read it.
        let _ = printed.line(&String::from_utf8_lossy(&line));
    }
}
