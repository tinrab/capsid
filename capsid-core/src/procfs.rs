use std::{error::Error as StdError, fmt, fs, io, str::FromStr, sync::OnceLock};

use uuid::Uuid;

use crate::units::{KIB, MIB};

const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

const MEMINFO: &str = "/proc/meminfo";

// Positions in /proc/<pid>/stat after the parenthesized command name, which
// may itself hold spaces and parentheses.
const STATE_FIELD: usize = 0;

const PARENT_FIELD: usize = 1;

const FLAGS_FIELD: usize = 6;

const START_TICKS_FIELD: usize = 19;

const PF_KTHREAD: u64 = 0x0020_0000;

#[derive(Debug)]
struct Malformed(&'static str);

impl fmt::Display for Malformed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "malformed {}", self.0)
    }
}

impl StdError for Malformed {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stat {
    pub state: char,

    pub parent: u32,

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

// The kernel's view of a process; the error is `NotFound` when no process has
// the PID.
pub fn stat(pid: u32) -> io::Result<Stat> {
    parse_stat(&fs::read_to_string(format!("/proc/{pid}/stat"))?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meminfo {
    pub total_mib: u64,

    pub available_mib: u64,
}

pub fn meminfo() -> io::Result<Meminfo> {
    parse_meminfo(&fs::read_to_string(MEMINFO)?)
}

// The kernel's identity for this boot, which changes on every restart.
pub fn boot_id() -> io::Result<Uuid> {
    static BOOT: OnceLock<Uuid> = OnceLock::new();
    if let Some(boot) = BOOT.get() {
        return Ok(*boot);
    }

    let boot = Uuid::parse_str(fs::read_to_string(BOOT_ID)?.trim())
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or_else(|| malformed("kernel boot ID"))?;
    Ok(*BOOT.get_or_init(|| boot))
}

fn parse_stat(text: &str) -> io::Result<Stat> {
    let fields: Vec<_> = text
        .rsplit_once(')')
        .ok_or_else(|| malformed("process stat"))?
        .1
        .split_whitespace()
        .collect();
    let field = |index: usize| {
        fields
            .get(index)
            .copied()
            .ok_or_else(|| malformed("process stat"))
    };
    Ok(Stat {
        state: field(STATE_FIELD)?
            .chars()
            .next()
            .ok_or_else(|| malformed("process state"))?,
        parent: number(field(PARENT_FIELD)?, "parent process")?,
        flags: number(field(FLAGS_FIELD)?, "process flags")?,
        start_ticks: number(field(START_TICKS_FIELD)?, "process start time")?,
    })
}

fn parse_meminfo(text: &str) -> io::Result<Meminfo> {
    let mib = |name: &'static str| -> io::Result<u64> {
        let kib = text
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            .and_then(|value| value.split_whitespace().next())
            .ok_or_else(|| malformed(name))?;
        Ok(number::<u64>(kib, name)?.saturating_mul(KIB) / MIB)
    };
    Ok(Meminfo {
        total_mib: mib("MemTotal")?,
        available_mib: mib("MemAvailable")?,
    })
}

fn number<T: FromStr>(text: &str, name: &'static str) -> io::Result<T> {
    text.parse().map_err(|_| malformed(name))
}

fn malformed(name: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, Malformed(name))
}

#[cfg(test)]
mod tests {
    use std::process;

    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_stat_reads_fields_after_a_command_name_with_spaces_and_parentheses() -> Result {
        let text = "42 (a (b) c) S 1 42 42 0 -1 2097152 9 10 11 12 13 14 15 16 17 18 19 20 21 22";
        let stat = parse_stat(text)?;
        assert_eq!(stat.state, 'S');
        assert_eq!(stat.parent, 1);
        assert!(stat.kernel_thread());
        assert_eq!(stat.start_ticks, 21);
        assert!(!stat.exited() && !stat.stopped());
        Ok(())
    }

    #[test]
    fn test_this_process_is_live_and_a_missing_one_is_not_found() -> Result {
        assert!(!stat(process::id())?.exited());
        let missing = stat(u32::MAX).map(|_| ());
        assert!(missing.is_err_and(|error| error.kind() == io::ErrorKind::NotFound));
        Ok(())
    }

    #[test]
    fn test_meminfo_reads_whole_field_names_in_mebibytes() -> Result {
        let text = "MemTotalX:  1 kB\nMemTotal:  2097152 kB\nMemAvailable:  1048576 kB\n";
        let memory = parse_meminfo(text)?;
        assert_eq!(memory.total_mib, 2048);
        assert_eq!(memory.available_mib, 1024);
        assert!(parse_meminfo("MemTotal: 1 kB\n").is_err());
        Ok(())
    }

    #[test]
    fn test_the_boot_id_is_stable_and_not_nil() -> Result {
        let boot = boot_id()?;
        assert!(!boot.is_nil());
        assert_eq!(boot_id()?, boot);
        Ok(())
    }
}
