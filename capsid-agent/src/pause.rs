use std::{fs, time::Duration};

use capsid_core::{IgnoreNotFound, poll_until, procfs};
use capsid_guest::{Error, Result};
use rustix::{
    io::Errno,
    process::{Pid, Signal, kill_process},
};

use crate::conversion::to_i32;

const PAUSE_TIMEOUT: Duration = Duration::from_secs(2);

const PAUSE_INTERVAL: Duration = Duration::from_millis(5);

const MAX_STOPPED: usize = 4096;

// The guest processes this pause stopped, by PID and start time, so a
// release continues only them and never a process that reused a PID.
#[derive(Default)]
pub(crate) struct Pause {
    stopped: Vec<(u32, u64)>,
}

impl Pause {
    // Stops every guest process but PID 1, the agent itself.
    pub(crate) fn stop_all(&mut self) -> Result<()> {
        poll_until(PAUSE_TIMEOUT, PAUSE_INTERVAL, || self.stop_moving())?
            .ok_or_else(|| Error::timed_out("guest process quiescence timed out"))
    }

    // Stops every running guest process; Some once none was left running.
    fn stop_moving(&mut self) -> Result<Option<()>> {
        let mut moving = false;
        for entry in fs::read_dir("/proc")? {
            let entry = entry?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|value| value.parse::<u32>().ok())
                .filter(|pid| *pid > 1)
            else {
                continue;
            };
            let Some(task) = procfs::stat(pid).ignore_not_found()? else {
                continue;
            };
            if task.kernel_thread() || task.stopped() || task.exited() {
                continue;
            }

            moving = true;
            if self.stopped.len() >= MAX_STOPPED {
                return Err(Error::conflict("too many guest processes to pause"));
            }
            match kill_process(guest_pid(pid)?, Signal::STOP) {
                Ok(()) => {
                    if !self.stopped.contains(&(pid, task.start_ticks)) {
                        self.stopped.push((pid, task.start_ticks));
                    }
                }
                Err(Errno::SRCH) => {}
                Err(failure) => return Err(failure.into()),
            }
        }
        Ok((!moving).then_some(()))
    }

    pub(crate) fn release(&self) -> Result<()> {
        for &(pid, ticks) in &self.stopped {
            if procfs::stat(pid)
                .ignore_not_found()?
                .is_some_and(|task| task.start_ticks == ticks && !task.exited())
            {
                match kill_process(guest_pid(pid)?, Signal::CONT) {
                    Ok(()) | Err(Errno::SRCH) => {}
                    Err(failure) => return Err(failure.into()),
                }
            }
        }
        Ok(())
    }
}

fn guest_pid(pid: u32) -> Result<Pid> {
    Pid::from_raw(to_i32(pid, "guest PID")?).ok_or_else(|| Error::out_of_range("guest PID"))
}
