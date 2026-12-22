use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    net::Ipv4Addr,
    os::fd::AsRawFd,
    process::{self, Command, Stdio},
    time::Duration,
};

use capsid_core::units::KIB;
use capsid_error::{Error, Result};
use serde::{Deserialize, de::DeserializeOwned};

const MAX_OUTPUT: u64 = 512 * KIB;
const MAX_ERROR_OUTPUT: u64 = 4 * KIB;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const THREAD_NAMESPACE: &str = "/proc/thread-self/ns/net";

// The namespace a command runs in: the calling thread's, the node namespace
// that the supervisor left after unsharing its own, or a container's.
#[derive(Clone, Copy)]
pub enum Namespace<'a> {
    Current,
    Node(&'a File),
    Container(&'a File),
}

impl Namespace<'_> {
    fn prefix(self) -> Vec<String> {
        match self {
            Self::Current => Vec::new(),
            Self::Node(file) | Self::Container(file) => vec![
                "nsenter".into(),
                format!("--net={}", descriptor_path(file)),
                "--".into(),
            ],
        }
    }
}

pub(crate) fn descriptor_path(file: &File) -> String {
    format!("/proc/{}/fd/{}", process::id(), file.as_raw_fd())
}

pub fn ip(namespace: Namespace<'_>, args: &[&str]) -> Result<()> {
    run(namespace, "ip", args, None).map(drop)
}

pub fn ip_json<T: DeserializeOwned>(namespace: Namespace<'_>, args: &[&str]) -> Result<Vec<T>> {
    let mut all = vec!["-json"];
    all.extend_from_slice(args);
    parse(&run(namespace, "ip", &all, None)?, "ip")
}

pub fn nft(namespace: Namespace<'_>, script: &str) -> Result<()> {
    run(namespace, "nft", &["-f", "-"], Some(script)).map(drop)
}

pub fn nft_list(namespace: Namespace<'_>, args: &[&str]) -> Result<Ruleset> {
    let mut all = vec!["-json", "list"];
    all.extend_from_slice(args);
    parse(&run(namespace, "nft", &all, None)?, "nft")
}

pub(crate) fn tool(name: &str, args: &[&str]) -> Result<()> {
    run(Namespace::Current, name, args, None).map(drop)
}

// conntrack exits 1 when nothing matched; that is the expected outcome after
// a namespace that never opened a flow.
pub(crate) fn delete_connections(source: Ipv4Addr) -> Result<()> {
    let source = source.to_string();
    let args = ["--delete", "--orig-src", &source, "--family", "ipv4"];
    match execute(
        Namespace::Current,
        "conntrack",
        &args,
        None,
        Stdout::Discard,
    )? {
        Output { success: true, .. } => Ok(()),
        Output {
            code: Some(1),
            error,
            ..
        } if nothing_deleted(&error) => Ok(()),
        output => Err(output.failure("conntrack")),
    }
}

fn nothing_deleted(message: &str) -> bool {
    let message = message.trim_end();
    message.lines().count() == 1
        && message.starts_with("conntrack v")
        && message.ends_with("(conntrack-tools): 0 flow entries have been deleted.")
}

fn parse<T: DeserializeOwned>(bytes: &[u8], name: &str) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|error| {
        Error::internal(format!("network command {name} returned unexpected JSON"))
            .with_source(error)
    })
}

fn run(
    namespace: Namespace<'_>,
    name: &str,
    args: &[&str],
    input: Option<&str>,
) -> Result<Vec<u8>> {
    let output = execute(namespace, name, args, input, Stdout::Capture)?;
    if !output.success {
        return Err(output.failure(name));
    }
    Ok(output.stdout)
}

#[derive(Clone, Copy)]
enum Stdout {
    Capture,
    Discard,
}

struct Output {
    success: bool,

    code: Option<i32>,

    status: String,

    stdout: Vec<u8>,

    error: String,
}

impl Output {
    fn failure(&self, name: &str) -> Error {
        Error::internal(format!(
            "network command {name} failed ({}): {}",
            self.status,
            self.error.escape_debug()
        ))
    }
}

fn execute(
    namespace: Namespace<'_>,
    name: &str,
    args: &[&str],
    input: Option<&str>,
    stdout_mode: Stdout,
) -> Result<Output> {
    let mut stdin = tempfile::tempfile()?;
    stdin.write_all(input.unwrap_or_default().as_bytes())?;
    stdin.seek(SeekFrom::Start(0))?;
    let mut stdout = tempfile::tempfile()?;
    let mut stderr = tempfile::tempfile()?;
    let prefix = namespace.prefix();
    let mut all = prefix
        .iter()
        .map(String::as_str)
        .chain([name])
        .chain(args.iter().copied());
    let program = all.next().unwrap_or(name);
    let mut child = Command::new(program)
        .args(all)
        .env("LC_ALL", "C")
        .stdin(stdin)
        .stdout(match stdout_mode {
            Stdout::Capture => Stdio::from(stdout.try_clone()?),
            Stdout::Discard => Stdio::null(),
        })
        .stderr(stderr.try_clone()?)
        .spawn()?;
    let Some(status) = capsid_host::wait_bounded(&mut child, COMMAND_TIMEOUT)? else {
        return Err(Error::timed_out(format!(
            "network command {name} timed out"
        )));
    };
    stdout.seek(SeekFrom::Start(0))?;
    stderr.seek(SeekFrom::Start(0))?;
    let stdout = capsid_protocol::read_bounded(stdout, MAX_OUTPUT).map_err(|error| {
        Error::internal(format!("network command {name} output is too large")).with_source(error)
    })?;
    let mut error = Vec::new();
    stderr.take(MAX_ERROR_OUTPUT).read_to_end(&mut error)?;
    Ok(Output {
        success: status.success(),
        code: status.code(),
        status: status.to_string(),
        stdout,
        error: String::from_utf8_lossy(&error).into_owned(),
    })
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Deserialize)]
pub(crate) struct Route {
    #[serde(default)]
    pub dst: Option<String>,

    #[serde(default)]
    pub dev: Option<String>,
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Deserialize)]
pub(crate) struct Link {
    pub ifname: String,

    #[serde(default)]
    pub ifalias: Option<String>,
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Deserialize)]
pub(crate) struct Interface {
    #[serde(default)]
    pub addr_info: Vec<InterfaceAddress>,
}

// no-slop-allow: require-deny-unknown-fields -- `ip` writes it, and may say more
#[derive(Deserialize)]
pub(crate) struct InterfaceAddress {
    #[serde(default)]
    pub local: Option<Ipv4Addr>,
}

// no-slop-allow: require-deny-unknown-fields -- `nft` writes it, and may say more
#[derive(Debug, Deserialize)]
pub struct Ruleset {
    pub nftables: Vec<Object>,
}

// Each object in `nft -json` output has exactly one key naming its kind.
// no-slop-allow: require-deny-unknown-fields -- `nft` writes it, and may say more
#[derive(Debug, Deserialize)]
pub struct Object {
    #[serde(default)]
    pub table: Option<Table>,

    #[serde(default)]
    pub set: Option<Set>,

    #[serde(default)]
    pub counter: Option<Counter>,
}

// no-slop-allow: require-deny-unknown-fields -- `nft` writes it, and may say more
#[derive(Debug, Deserialize)]
pub struct Counter {
    pub table: String,

    pub name: String,

    pub packets: u64,
}

// no-slop-allow: require-deny-unknown-fields -- `nft` writes it, and may say more
#[derive(Debug, Deserialize)]
pub struct Table {
    pub family: String,

    pub name: String,

    #[serde(default)]
    pub comment: Option<String>,
}

// no-slop-allow: require-deny-unknown-fields -- `nft` writes it, and may say more
#[derive(Debug, Deserialize)]
pub struct Set {
    pub family: String,

    pub table: String,

    pub name: String,

    #[serde(default)]
    pub elem: Option<Vec<Element>>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Element {
    Address(Ipv4Addr),

    Other(serde_json::Value),
}

pub(crate) const FAMILY: &str = "inet";

impl Ruleset {
    pub(crate) fn tables(&self) -> impl Iterator<Item = &Table> {
        self.nftables
            .iter()
            .filter_map(|object| object.table.as_ref())
    }

    pub fn counters(&self) -> impl Iterator<Item = &Counter> {
        self.nftables
            .iter()
            .filter_map(|object| object.counter.as_ref())
    }

    pub(crate) fn sets(&self) -> impl Iterator<Item = &Set> {
        self.nftables
            .iter()
            .filter_map(|object| object.set.as_ref())
            .filter(|set| set.family == FAMILY)
    }

    pub(crate) fn table(&self, name: &str) -> Option<&Table> {
        self.tables()
            .find(|table| table.family == FAMILY && table.name == name)
    }

    pub(crate) fn set(&self, table: &str, name: &str) -> Option<&Set> {
        self.sets()
            .find(|set| set.table == table && set.name == name)
    }
}

impl Set {
    pub(crate) fn elements(&self) -> &[Element] {
        self.elem.as_deref().unwrap_or_default()
    }

    pub(crate) fn addresses(&self) -> impl Iterator<Item = Ipv4Addr> + '_ {
        self.elements().iter().filter_map(|element| match element {
            Element::Address(address) => Some(*address),
            Element::Other(_) => None,
        })
    }

    pub(crate) fn holds_only(&self, address: Ipv4Addr) -> bool {
        self.elements() == [Element::Address(address)]
    }
}
