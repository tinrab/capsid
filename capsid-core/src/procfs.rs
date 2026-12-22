use std::{
    collections::HashMap,
    error::Error as StdError,
    fmt, fs, io,
    os::unix::fs::MetadataExt as _,
    path::{Path, PathBuf},
    str::FromStr,
    sync::OnceLock,
    time::Duration,
};

use rustix::{
    fs::{major, minor},
    param,
};
use uuid::Uuid;

use crate::units::{KIB, MIB, SECOND_MS};

const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

const MEMINFO: &str = "/proc/meminfo";

const CGROUPS: &str = "/sys/fs/cgroup";

// Positions in /proc/<pid>/stat after the parenthesized command name, which
// may itself hold spaces and parentheses.
const STATE_FIELD: usize = 0;

const PARENT_FIELD: usize = 1;

const FLAGS_FIELD: usize = 6;

// Its own time in user and kernel mode, then that of the children it waited for.
const CPU_FIELDS: [usize; 4] = [11, 12, 13, 14];

const START_TICKS_FIELD: usize = 19;

const RESIDENT_FIELD: usize = 21;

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

    cpu_ticks: u64,

    resident_pages: u64,
}

impl Stat {
    pub fn exited(&self) -> bool {
        matches!(self.state, 'Z' | 'X')
    }

    pub fn stopped(&self) -> bool {
        matches!(self.state, 'T' | 't')
    }

    fn resident_bytes(&self) -> u64 {
        u64::try_from(param::page_size()).map_or(0, |page| self.resident_pages.saturating_mul(page))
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

// How to count the memory of a tree of processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Memory {
    // What each process maps. It's quick, and right for a process that shares
    // nothing large.
    Resident,

    // Pages that several processes map are divided among them.
    Proportional,
}

// What a process and all below it have used.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeUsage {
    cpu_ticks: u64,

    memory_bytes: u64,
}

impl TreeUsage {
    pub fn cpu_time(&self) -> Duration {
        let hertz = param::clock_ticks_per_second().max(1);
        Duration::from_millis(self.cpu_ticks.saturating_mul(SECOND_MS) / hertz)
    }

    pub fn memory_bytes(&self) -> u64 {
        self.memory_bytes
    }
}

// Every process there is at one moment.
pub struct Processes {
    stats: HashMap<u32, Stat>,

    children: HashMap<u32, Vec<u32>>,
}

impl Processes {
    pub fn read() -> io::Result<Self> {
        let mut stats = HashMap::new();
        for entry in fs::read_dir("/proc")? {
            let name = entry?.file_name();
            // One that ends meanwhile is left out.
            if let Some(pid) = name.to_str().and_then(|name| name.parse().ok())
                && let Ok(stat) = stat(pid)
            {
                stats.insert(pid, stat);
            }
        }

        let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
        for (pid, stat) in &stats {
            children.entry(stat.parent).or_default().push(*pid);
        }
        Ok(Self { stats, children })
    }

    // None if the process that started then is gone.
    pub fn tree(&self, root: u32, start_ticks: u64, memory: Memory) -> Option<TreeUsage> {
        self.stats
            .get(&root)
            .filter(|stat| stat.start_ticks == start_ticks)?;
        let mut usage = TreeUsage::default();
        let mut pending = vec![root];
        while let Some(pid) = pending.pop() {
            if let Some(stat) = self.stats.get(&pid) {
                usage.cpu_ticks = usage.cpu_ticks.saturating_add(stat.cpu_ticks);
                // Only its owner and root may read a process's share.
                let share = match memory {
                    Memory::Proportional => proportional(pid).ok(),
                    Memory::Resident => None,
                };
                usage.memory_bytes = usage
                    .memory_bytes
                    .saturating_add(share.unwrap_or_else(|| stat.resident_bytes()));
            }

            pending.extend(self.children.get(&pid).into_iter().flatten());
        }
        Some(usage)
    }
}

fn proportional(pid: u32) -> io::Result<u64> {
    let text = fs::read_to_string(format!("/proc/{pid}/smaps_rollup"))?;
    let kib = text
        .lines()
        .find_map(|line| line.strip_prefix("Pss:"))
        .and_then(|rest| rest.split_whitespace().next())
        .ok_or_else(|| malformed("process memory map"))?;
    Ok(number::<u64>(kib, "process memory map")?.saturating_mul(KIB))
}

// What the control group of a process holds, without files that the kernel
// keeps only because nothing else needs the room.
pub fn group_memory(pid: u32) -> io::Result<u64> {
    let group = fs::read_to_string(format!("/proc/{pid}/cgroup"))?;
    let path = group
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))
        .filter(|path| !path.is_empty())
        .ok_or_else(|| malformed("control group"))?;
    let group = Path::new(CGROUPS).join(path);
    let held: u64 = number(
        fs::read_to_string(group.join("memory.current"))?.trim(),
        "control group memory",
    )?;
    let stat = fs::read_to_string(group.join("memory.stat"))?;
    let idle = stat
        .lines()
        .find_map(|line| line.strip_prefix("inactive_file "))
        .ok_or_else(|| malformed("control group memory"))?;
    Ok(held.saturating_sub(number(idle, "control group memory")?))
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
    let mut cpu_ticks = 0_u64;
    for index in CPU_FIELDS {
        cpu_ticks = cpu_ticks.saturating_add(number(field(index)?, "process CPU time")?);
    }
    Ok(Stat {
        cpu_ticks,
        resident_pages: number(field(RESIDENT_FIELD)?, "process memory")?,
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
    // no-slop-allow: no-discarded-error -- the parse error says less than the name of the malformed file
    text.parse().map_err(|_| malformed(name))
}

fn malformed(name: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, Malformed(name))
}

// A mount may name an alias of its device; the device number can't.
pub fn block_device(path: &Path) -> io::Result<PathBuf> {
    let device = fs::metadata(path)?.dev();
    let uevent = fs::read_to_string(format!(
        "/sys/dev/block/{}:{}/uevent",
        major(device),
        minor(device)
    ))?;
    uevent
        .lines()
        .find_map(|line| line.strip_prefix("DEVNAME="))
        .map(|name| Path::new("/dev").join(name))
        .ok_or_else(|| io::ErrorKind::NotFound.into())
}

#[cfg(test)]
mod tests {
    use std::process;

    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_stat_reads_fields_after_a_command_name_with_spaces_and_parentheses() -> Result {
        let text =
            "42 (a (b) c) S 1 42 42 0 -1 2097152 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23";
        let stat = parse_stat(text)?;
        assert_eq!(stat.state, 'S');
        assert_eq!(stat.parent, 1);
        assert!(stat.kernel_thread());
        assert_eq!(stat.start_ticks, 21);
        assert_eq!(stat.cpu_ticks, 13 + 14 + 15 + 16);
        assert_eq!(stat.resident_pages, 23);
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
    fn test_a_tree_holds_the_processes_below_its_root() -> Result {
        let mut child = process::Command::new("sleep").arg("30").spawn()?;
        let all = Processes::read()?;
        let own = stat(process::id())?;
        let usage = all.tree(process::id(), own.start_ticks, Memory::Resident);
        let below = all.tree(child.id(), stat(child.id())?.start_ticks, Memory::Resident);
        child.kill()?;
        child.wait()?;
        let (usage, below) = (usage.ok_or("no root")?, below.ok_or("no child")?);
        assert!(usage.memory_bytes() > below.memory_bytes());
        assert!(
            all.tree(process::id(), own.start_ticks + 1, Memory::Resident)
                .is_none()
        );
        // Both map the same libraries, and share them.
        let shared = all.tree(process::id(), own.start_ticks, Memory::Proportional);
        assert!(shared.ok_or("no tree")?.memory_bytes() > 0);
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
