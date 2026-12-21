use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    str::FromStr,
};

use capsid_core::{is_default, named_enum, one, range, string_newtype, units::KIB};
use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, Runtime, Validate,
    error::{Error, Result},
};

pub const MAX_COUNT: u8 = 64;

const MAX_KINDS: usize = 8;

const ANY: &str = "any";

const MAX_REASON_LEN: usize = 256;

const MAX_KIND_LEN: usize = 48;

// Words of a product name that say nothing about which GPU it is.
const FILLER: [&str; 18] = [
    "nvidia",
    "geforce",
    "tesla",
    "graphics",
    "generation",
    "gpu",
    "device",
    "pcie",
    "nvl",
    "sxm",
    "sxm2",
    "sxm3",
    "sxm4",
    "sxm5",
    "hbm2",
    "hbm2e",
    "hbm3",
    "hbm3e",
];

// The memory sizes in GB that GPUs are sold with.
const SIZES: [u64; 22] = [
    4, 6, 8, 10, 11, 12, 16, 20, 24, 32, 40, 48, 64, 72, 80, 94, 96, 128, 141, 180, 192, 288,
];

// How much of it the driver and error correction take at most.
const MAX_HIDDEN_PERCENT: u64 = 7;

const PERCENT: u64 = 100;

string_newtype! {
    // A short name for GPUs that are alike, such as `h100-80gb`.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Kind(String);
    error = Error;
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(Kind);

impl Kind {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let edge = |byte: Option<&u8>| byte.is_some_and(u8::is_ascii_alphanumeric);
        if value.len() > MAX_KIND_LEN
            || !edge(value.as_bytes().first())
            || !edge(value.as_bytes().last())
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(Error::invalid(format!(
                "a GPU kind has 1 to {MAX_KIND_LEN} lowercase letters, digits, and dashes, such as h100-80gb"
            )));
        }
        Ok(Self(value))
    }

    // For a product whose name makes no kind.
    pub fn unnamed(memory_mib: u64) -> Self {
        Self(format!("gpu-{}gb", memory_mib.div_ceil(KIB)))
    }

    // Names the kind of a product by its model and its memory, whose size the
    // product's name may say already.
    pub fn of(product: &str, memory_mib: u64) -> Result<Self> {
        let product = product.to_ascii_lowercase();
        let (mut model, mut size) = (Vec::new(), None);
        for word in product
            .split(|symbol: char| !symbol.is_ascii_alphanumeric())
            .filter(|word| !word.is_empty() && !FILLER.contains(word))
        {
            match word.strip_suffix("gb").map(str::parse::<u64>) {
                Some(Ok(sold)) => size = Some(sold),
                _ => model.push(word),
            }
        }

        let size = size.unwrap_or_else(|| sold_size(memory_mib));
        Self::create(format!("{}-{size}gb", model.join("-")))
    }
}

// Drivers report a little less than the size that a product is sold with.
fn sold_size(memory_mib: u64) -> u64 {
    let reported = memory_mib.div_ceil(KIB);
    SIZES
        .into_iter()
        .find(|&size| size >= reported)
        .filter(|size| reported * PERCENT >= size * (PERCENT - MAX_HIDDEN_PERCENT))
        .unwrap_or(reported)
}

// The GPUs that an instance asks for. They are all of one kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Request {
    // In the order of preference; any kind when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kinds: Vec<Kind>,

    #[serde(default = "one::<u8>", skip_serializing_if = "is_one")]
    pub count: u8,

    // The least memory that each GPU has.
    #[serde(default, skip_serializing_if = "is_default")]
    pub memory_mib: u64,
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes a reference"
)]
fn is_one(count: &u8) -> bool {
    *count == 1
}

impl Request {
    // The kinds as they are written.
    pub fn wanted(&self) -> String {
        if self.kinds.is_empty() {
            return ANY.to_owned();
        }

        let kinds: Vec<&str> = self.kinds.iter().map(Kind::as_str).collect();
        kinds.join(",")
    }

    // Where a device stands in the order of preference; `None` if it won't do.
    pub fn preference(&self, kind: &Kind, memory_mib: u64) -> Option<usize> {
        if memory_mib < self.memory_mib {
            return None;
        }

        if self.kinds.is_empty() {
            return Some(0);
        }
        self.kinds.iter().position(|wanted| wanted == kind)
    }
}

// `any`, or kinds such as `h100-80gb,a100-80gb`, with `:2` for two GPUs.
impl FromStr for Request {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        let (kinds, count) = match text.split_once(':') {
            Some((kinds, count)) => (
                kinds,
                count.parse().map_err(|error| {
                    Error::invalid(format!("{count} is not a number of GPUs")).with_source(error)
                })?,
            ),
            None => (text, 1),
        };
        let request = Self {
            kinds: if kinds == ANY {
                Vec::new()
            } else {
                kinds.split(',').map(Kind::create).collect::<Result<_>>()?
            },
            count,
            memory_mib: 0,
        };
        request.validate()?;
        Ok(request)
    }
}

impl Validate for Request {
    fn validate(&self) -> Result<()> {
        range::check("gpu count", self.count, 1..=MAX_COUNT)?;
        if self.kinds.len() > MAX_KINDS
            || self.kinds.iter().collect::<BTreeSet<_>>().len() != self.kinds.len()
        {
            return Err(Error::invalid(format!(
                "a GPU request names at most {MAX_KINDS} different kinds"
            )));
        }
        Ok(())
    }
}

// Some of all kinds of GPU, written `all`, `none`, or kinds with commas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Kinds {
    Only(BTreeSet<Kind>),

    Except(BTreeSet<Kind>),
}

impl Kinds {
    pub const ALL: Self = Self::Except(BTreeSet::new());

    pub const NONE: Self = Self::Only(BTreeSet::new());

    pub fn contains(&self, kind: &Kind) -> bool {
        match self {
            Self::Only(kinds) => kinds.contains(kind),
            Self::Except(kinds) => !kinds.contains(kind),
        }
    }

    // What is in both.
    pub fn narrow(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Except(left), Self::Except(right)) => Self::Except(left | right),
            (Self::Only(kinds), filter) | (filter, Self::Only(kinds)) => Self::Only(
                kinds
                    .iter()
                    .filter(|kind| filter.contains(kind))
                    .cloned()
                    .collect(),
            ),
        }
    }
}

impl Default for Kinds {
    fn default() -> Self {
        Self::ALL
    }
}

impl FromStr for Kinds {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        Ok(match text {
            "all" => Self::ALL,
            "none" => Self::NONE,
            kinds => Self::Only(kinds.split(',').map(Kind::create).collect::<Result<_>>()?),
        })
    }
}

impl fmt::Display for Kinds {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list =
            |kinds: &BTreeSet<Kind>| kinds.iter().map(Kind::as_str).collect::<Vec<_>>().join(",");
        match self {
            Self::Only(kinds) if kinds.is_empty() => formatter.write_str("none"),
            Self::Only(kinds) => formatter.write_str(&list(kinds)),
            Self::Except(kinds) if kinds.is_empty() => formatter.write_str("all"),
            Self::Except(kinds) => write!(formatter, "all except {}", list(kinds)),
        }
    }
}

// How many GPUs a project may have: `8` in all, or `h100-80gb=4` of one kind.
// `none` instead of a number clears the limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limit {
    pub kind: Option<Kind>,

    pub count: Option<u32>,
}

impl FromStr for Limit {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        let (kind, count) = match text.split_once('=') {
            Some((kind, count)) => (Some(Kind::create(kind)?), count),
            None => (None, text),
        };
        let count = match count {
            "none" => None,
            count => Some(count.parse().map_err(|error| {
                Error::invalid("a GPU limit is a number, or KIND=NUMBER such as h100-80gb=4")
                    .with_source(error)
            })?),
        };
        Ok(Self { kind, count })
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Vendor {
        Nvidia = "nvidia",
    }
}

// Whether a GPU takes new work, as its worker last saw it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Ready,

    // The driver asks for a reset, a drain, or a reboot.
    Unhealthy { reason: String },

    // An operator took it out, or a reset between two customers failed.
    Withdrawn { reason: String },

    // The driver did not answer.
    Unknown { reason: String },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Ready = "ready",
        Unhealthy = "unhealthy",
        Withdrawn = "withdrawn",
        Unknown = "unknown",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Ready => StateKind::Ready,
            Self::Unhealthy { .. } => StateKind::Unhealthy,
            Self::Withdrawn { .. } => StateKind::Withdrawn,
            Self::Unknown { .. } => StateKind::Unknown,
        }
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Ready => None,
            Self::Unhealthy { reason } | Self::Withdrawn { reason } | Self::Unknown { reason } => {
                Some(reason)
            }
        }
    }
}

// What a GPU did when the driver was last asked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Use {
    // How much of the time it ran something.
    pub busy_percent: u32,

    pub memory_mib: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watts: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub celsius: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Gpu {
    pub uuid: String,

    pub vendor: Vendor,

    pub product: String,

    pub kind: Kind,

    pub memory_mib: u64,

    pub driver: String,

    pub state: State,

    // The runtimes that can use it.
    pub runtimes: BTreeSet<Runtime>,

    // The instance it is assigned to, which may be a stopped container.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<InstanceId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<Use>,

    // Why a runtime that the worker has cannot use it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub refusals: BTreeMap<Runtime, String>,
}

impl Gpu {
    pub fn offered(&self, runtime: Runtime) -> bool {
        self.state == State::Ready && self.runtimes.contains(&runtime)
    }
}

// Takes a GPU out of service for a reason, or puts it back without one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Withdrawal {
    pub uuid: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl Validate for Withdrawal {
    fn validate(&self) -> Result<()> {
        if self
            .reason
            .as_ref()
            .is_some_and(|reason| reason.trim().is_empty() || reason.len() > MAX_REASON_LEN)
        {
            return Err(Error::invalid(format!(
                "a reason has 1 to {MAX_REASON_LEN} bytes"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_kinds_come_from_the_product_and_its_memory() -> Result {
        for (product, memory_mib, kind) in [
            ("NVIDIA H100 80GB HBM3", 81_559, "h100-80gb"),
            ("NVIDIA A100-SXM4-80GB", 81_920, "a100-80gb"),
            ("NVIDIA A40", 46_068, "a40-48gb"),
            ("NVIDIA H200", 143_771, "h200-141gb"),
            ("Tesla T4", 15_360, "t4-16gb"),
            ("NVIDIA L4", 23_034, "l4-24gb"),
            ("NVIDIA GeForce RTX 4090", 24_564, "rtx-4090-24gb"),
        ] {
            assert_eq!(Kind::of(product, memory_mib)?.as_str(), kind, "{product}");
        }
        for invalid in ["", "H100", "-h100", "h100-", "h100 80gb"] {
            assert!(Kind::create(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn test_sets_of_kinds_only_narrow() -> Result {
        let (one, two): (Kinds, Kinds) = ("h100-80gb,l4-24gb".parse()?, "l4-24gb".parse()?);
        assert_eq!(one.narrow(&two), two);
        assert_eq!(Kinds::ALL.narrow(&one), one);
        assert_eq!(one.narrow(&Kinds::NONE), Kinds::NONE);
        let except = Kinds::Except(BTreeSet::from([Kind::create("l4-24gb")?]));
        assert_eq!(one.narrow(&except), "h100-80gb".parse()?);
        assert!(
            !Kinds::ALL
                .narrow(&except)
                .contains(&Kind::create("l4-24gb")?)
        );
        Ok(())
    }

    #[test]
    fn test_a_request_prefers_its_kinds_in_order_and_needs_the_memory() -> Result {
        let (h100, a100) = (Kind::create("h100-80gb")?, Kind::create("a100-40gb")?);
        let request: Request = serde_json::from_value(serde_json::json!({
            "kinds": ["h100-80gb", "a100-40gb"], "memory_mib": 40_000
        }))?;
        request.validate()?;
        assert_eq!(request.count, 1);
        assert_eq!(request.preference(&h100, 81_559), Some(0));
        assert_eq!(request.preference(&a100, 40_960), Some(1));
        assert_eq!(request.preference(&a100, 39_000), None);
        assert_eq!(request.preference(&Kind::create("l4-24gb")?, 81_559), None);
        let any: Request = serde_json::from_value(serde_json::json!({}))?;
        assert_eq!(any.preference(&a100, 1), Some(0));
        assert_eq!("any".parse::<Request>()?, any);
        assert_eq!(
            "h100-80gb,a100-40gb:2".parse::<Request>()?,
            Request {
                count: 2,
                memory_mib: 0,
                ..request
            }
        );
        for invalid in ["", "any:0", "any:x", "h100-80gb,"] {
            assert!(invalid.parse::<Request>().is_err(), "{invalid}");
        }

        let twice = Request {
            kinds: vec![h100.clone(), h100],
            ..any.clone()
        };
        assert!(twice.validate().is_err());
        assert!(Request { count: 0, ..any }.validate().is_err());
        Ok(())
    }
}
