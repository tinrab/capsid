use std::{
    collections::HashMap,
    fs, io,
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

use crate::{
    IgnoreNotFound as _,
    error::{Category, Failure},
    units::{KIB, MIB, SECOND_MS},
};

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

// What a process and all below it have used. Pages that several processes map,
// as the forks of a checkpoint do, are divided among them.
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

    pub fn pids(&self) -> impl Iterator<Item = u32> {
        self.stats.keys().copied()
    }

    // None if the process that started then is gone.
    pub fn tree(&self, root: u32, start_ticks: u64) -> Option<TreeUsage> {
        self.stats
            .get(&root)
            .filter(|stat| stat.start_ticks == start_ticks)?;
        let mut usage = TreeUsage::default();
        let mut pending = vec![root];
        while let Some(pid) = pending.pop() {
            if let Some(stat) = self.stats.get(&pid) {
                usage.cpu_ticks = usage.cpu_ticks.saturating_add(stat.cpu_ticks);
                // Only its owner and root may read a process's share.
                let share = proportional(pid).ok();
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
    Ok(cgroup_memory(&Path::new(CGROUPS).join(path))?.used_bytes())
}

// What the kernel counts for a control group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupMemory {
    held_bytes: u64,

    // Files that no process has mapped and that are on the disk as they are.
    droppable_bytes: u64,

    // Written to the host's swap alone.
    pub swapped_bytes: u64,

    // How often the group was slowed for being over its soft limit.
    pub slowed: u64,
}

impl GroupMemory {
    // What the kernel can't take back without the group noticing.
    pub fn used_bytes(self) -> u64 {
        self.held_bytes.saturating_sub(self.droppable_bytes)
    }
}

pub fn cgroup_memory(group: &Path) -> io::Result<GroupMemory> {
    const NAME: &str = "control group memory";
    let stat = fs::read_to_string(group.join("memory.stat"))?;
    let events = fs::read_to_string(group.join("memory.events"))?;
    let bytes = |field| statistic(&stat, field, NAME);
    // Shared memory counts as files, and as mapped ones.
    let mapped = bytes("file_mapped")?.max(bytes("shmem")?);
    // A kernel without swap has no such file.
    let swapped_bytes: u64 = fs::read_to_string(group.join("memory.swap.current"))
        .ignore_not_found()?
        .map(|text| number(text.trim(), NAME))
        .transpose()?
        .unwrap_or_default();
    Ok(GroupMemory {
        held_bytes: number(
            fs::read_to_string(group.join("memory.current"))?.trim(),
            NAME,
        )?,
        droppable_bytes: bytes("file")?
            .saturating_sub(mapped)
            .saturating_sub(bytes("file_dirty")?)
            .saturating_sub(bytes("file_writeback")?),
        swapped_bytes: swapped_bytes.saturating_sub(bytes("swapcached")?),
        slowed: statistic(&events, "high", NAME)?,
    })
}

fn statistic(text: &str, field: &str, name: &'static str) -> io::Result<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(' '))
        .ok_or_else(|| malformed(name))
        .and_then(|value| number(value, name))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meminfo {
    pub total_mib: u64,

    pub free_mib: u64,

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
        free_mib: mib("MemFree")?,
        available_mib: mib("MemAvailable")?,
    })
}

fn number<T: FromStr>(text: &str, name: &'static str) -> io::Result<T> {
    // no-slop-allow: no-discarded-error -- the parse error says less than the name of the malformed file
    text.parse().map_err(|_| malformed(name))
}

fn malformed(name: &'static str) -> io::Error {
    Failure::new(Category::Internal, format!("malformed {name}")).into_io()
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
