use std::{fs, io};

use crate::{Error, Result};

// Positions in /proc/<pid>/stat after the parenthesized command name.
const STATE_FIELD: usize = 0;

const FLAGS_FIELD: usize = 6;

const START_TICKS_FIELD: usize = 19;

const PF_KTHREAD: u64 = 0x0020_0000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stat {
    pub state: char,

    pub flags: u64,

    pub start_ticks: u64,
}

impl Stat {
    pub fn exited(&self) -> bool {
        matches!(self.state, 'Z' | 'X')
    }

    pub fn stopped(&self) -> bool {
        matches!(self.state, 'T' | 't')
    }

    pub fn kernel_thread(&self) -> bool {
        self.flags & PF_KTHREAD != 0
    }
}

// The kernel's view of a process, or None when no process has the PID.
pub fn stat(pid: u32) -> Result<Option<Stat>> {
    let text = match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    parse(&text).map(Some)
}

fn parse(text: &str) -> Result<Stat> {
    let fields: Vec<_> = text
        .rsplit_once(')')
        .ok_or(Error::Corrupt("invalid process stat"))?
        .1
        .split_whitespace()
        .collect();
    let field = |index: usize| {
        fields
            .get(index)
            .copied()
            .ok_or(Error::Corrupt("missing process stat field"))
    };
    let number = |index: usize| {
        field(index)?
            .parse::<u64>()
            .map_err(|_| Error::Corrupt("invalid process stat field"))
    };
    Ok(Stat {
        state: field(STATE_FIELD)?
            .chars()
            .next()
            .ok_or(Error::Corrupt("missing process state"))?,
        flags: number(FLAGS_FIELD)?,
        start_ticks: number(START_TICKS_FIELD)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stat_reads_fields_after_a_command_name_with_spaces_and_parentheses() -> Result<()> {
        let text = "42 (a (b) c) S 1 42 42 0 -1 2097152 9 10 11 12 13 14 15 16 17 18 19 20 21 22";
        let stat = parse(text)?;
        assert_eq!(stat.state, 'S');
        assert!(stat.kernel_thread());
        assert_eq!(stat.start_ticks, 21);
        assert!(!stat.exited() && !stat.stopped());
        Ok(())
    }

    #[test]
    fn test_this_process_is_live() -> Result<()> {
        let stat = stat(std::process::id())?.ok_or(Error::NotFound("test process"))?;
        assert!(!stat.exited());
        Ok(())
    }
}
