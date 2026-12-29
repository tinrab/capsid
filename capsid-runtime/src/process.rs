use std::{
    fmt,
    io::Write as _,
    process::{Child, ChildStderr, ChildStdin, ChildStdout, ExitStatus},
    time::Duration,
};

use crate::{
    Error, Result, docker,
    gvisor::{SAVE_REQUEST, THAW_REQUEST},
};

// How long a launcher may take to end its sandbox and unmount its disks.
const LAUNCHER_EXIT_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug)]
pub enum Process {
    Child(Child),
    Launcher(Launcher),
    Container(docker::Container),
}

impl Process {
    pub fn id(&self) -> u32 {
        match self {
            Self::Child(child) => child.id(),
            Self::Launcher(launcher) => launcher.id(),
            Self::Container(container) => container.id(),
        }
    }

    pub fn try_wait(&mut self) -> Result<Option<Exit>> {
        match self {
            Self::Child(child) => Ok(child.try_wait()?.map(Exit::from)),
            Self::Launcher(launcher) => Ok(launcher.child.try_wait()?.map(Exit::from)),
            Self::Container(container) => container.try_wait(),
        }
    }

    pub fn kill(&mut self) -> Result<()> {
        match self {
            Self::Child(child) => Ok(child.kill()?),
            Self::Launcher(launcher) => {
                launcher.lifeline = None;
                Ok(())
            }
            Self::Container(container) => container.kill(),
        }
    }

    pub fn wait(&mut self) -> Result<Exit> {
        match self {
            Self::Child(child) => Ok(child.wait()?.into()),
            Self::Launcher(launcher) => launcher.wait(),
            Self::Container(container) => container.wait(),
        }
    }

    // Asks a gVisor attempt's launcher to save its sandbox, whose disks then
    // stand still until it is asked to thaw them.
    pub fn save(&mut self) -> Result<()> {
        self.ask_launcher(&SAVE_REQUEST)
    }

    pub fn thaw(&mut self) -> Result<()> {
        self.ask_launcher(&THAW_REQUEST)
    }

    fn ask_launcher(&mut self, request: &[u8]) -> Result<()> {
        match self {
            Self::Launcher(Launcher {
                lifeline: Some(lifeline),
                ..
            }) => Ok(lifeline.write_all(request)?),
            _ => Err(Error::unsupported("this runtime has no launcher")),
        }
    }

    // The output of a process that this one started.
    pub fn take_output(&mut self) -> Option<(ChildStdout, ChildStderr)> {
        let child = match self {
            Self::Child(child) => child,
            Self::Launcher(launcher) => &mut launcher.child,
            Self::Container(_) => return None,
        };
        child.stdout.take().zip(child.stderr.take())
    }
}

// A gVisor attempt's launcher, which ends its sandbox and unmounts its disks
// once the pipe to its standard input closes.
#[derive(Debug)]
pub struct Launcher {
    child: Child,

    lifeline: Option<ChildStdin>,
}

impl Launcher {
    pub fn new(mut child: Child) -> Self {
        let lifeline = child.stdin.take();
        Self { child, lifeline }
    }

    pub fn id(&self) -> u32 {
        self.child.id()
    }

    pub fn exited(&mut self) -> Result<bool> {
        Ok(self.child.try_wait()?.is_some())
    }

    pub fn start(&mut self) -> Result<()> {
        if let Some(lifeline) = &mut self.lifeline {
            capsid_host::send_start_token(lifeline)?;
        }
        Ok(())
    }

    fn wait(&mut self) -> Result<Exit> {
        self.lifeline = None;
        let status = match capsid_host::wait_bounded(&mut self.child, LAUNCHER_EXIT_TIMEOUT)? {
            Some(status) => status,
            // `wait_bounded` killed and reaped it, and `wait` returns that status.
            None => self.child.wait()?,
        };
        Ok(status.into())
    }
}

impl Drop for Launcher {
    // A launch that fails halfway must not leave its launcher behind.
    fn drop(&mut self) {
        let _ = self.wait();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exit {
    code: Option<i32>,

    description: String,
}

impl Exit {
    pub(crate) fn from_code(code: Option<i32>) -> Self {
        Self {
            description: code.map_or_else(
                || "exit status unknown".to_owned(),
                |code| format!("exit status: {code}"),
            ),
            code,
        }
    }

    pub fn exit_code(&self) -> Option<i32> {
        self.code
    }
}

impl From<ExitStatus> for Exit {
    fn from(status: ExitStatus) -> Self {
        Self {
            code: status.code(),
            description: status.to_string(),
        }
    }
}

impl fmt::Display for Exit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.description)
    }
}
