use capsid_core::{len_u64, units::MIB};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};

use crate::{
    DurableClassId, Error, Result,
    conversion::to_usize,
    guest::{STORAGE_ALARMS_PATH, STORAGE_OBJECT_STATES_PATH, STORAGE_OBJECTS_PATH},
    time::UnixMillis,
};

// The most page bytes one commit carries; a larger transaction resets its
// object instead.
pub const MAX_COMMIT_BYTES: u64 = 32 * MIB;

// The header line holds a page number per page, so it grows with the commit.
const MAX_HEADER_BYTES: u64 = MIB;

// The longest encoded commit: the header line, its newline, and the pages.
pub const MAX_ENCODED_COMMIT_BYTES: u64 = MAX_COMMIT_BYTES + MAX_HEADER_BYTES + 1;

const MIN_PAGE_SIZE: u32 = 512;

const MAX_PAGE_SIZE: u32 = 65_536;

const MAX_KEY_BYTES: usize = 128;

// The sequence of the last commit in the database file a host reads.
pub const SEQUENCE_HEADER: &str = "x-capsid-durable-sequence";

// What a key in a path escapes: all but RFC 3986's unreserved characters.
const KEY_ESCAPED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

// One transaction of one object's SQLite database: the pages it wrote and
// the database's length after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    pub class: DurableClassId,

    pub shard: u16,

    pub generation: u64,

    pub key: String,

    // Per object, from 1, one more than the commit before it.
    pub sequence: u64,

    pub page_size: u32,

    pub size_pages: u32,

    // In ascending page order, each `page_size` bytes long.
    pub pages: Vec<Page>,

    // When the object's alarm is due after the commit, so that replicas index
    // alarms without opening the database.
    pub alarm_at: Option<UnixMillis>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    // From 1, as SQLite numbers pages.
    pub number: u32,

    pub data: Vec<u8>,
}

// The first line of an encoded commit; the page bytes follow it in the order
// of `pages`.
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Header {
    class: DurableClassId,

    shard: u16,

    generation: u64,

    key: String,

    sequence: u64,

    page_size: u32,

    size_pages: u32,

    pages: Vec<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    alarm_at: Option<UnixMillis>,
}

impl Commit {
    // The length of the object's database after the commit.
    pub fn bytes(&self) -> u64 {
        u64::from(self.size_pages) * u64::from(self.page_size)
    }

    fn page_bytes(&self) -> u64 {
        len_u64(self.pages.len()).saturating_mul(u64::from(self.page_size))
    }

    // A JSON header line, then the raw pages, so a page is not base64.
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let header = Header {
            class: self.class,
            shard: self.shard,
            generation: self.generation,
            key: self.key.clone(),
            sequence: self.sequence,
            page_size: self.page_size,
            size_pages: self.size_pages,
            pages: self.pages.iter().map(|page| page.number).collect(),
            alarm_at: self.alarm_at,
        };
        let mut encoded = serde_json::to_vec(&header)?;
        encoded.push(b'\n');
        for page in &self.pages {
            encoded.extend_from_slice(&page.data);
        }
        Ok(encoded)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let newline = encoded
            .iter()
            .take(to_usize(MAX_HEADER_BYTES, "commit header bytes")? + 1)
            .position(|byte| *byte == b'\n')
            .ok_or_else(|| Error::invalid("a commit starts with a header line"))?;
        let header: Header = serde_json::from_slice(&encoded[..newline])?;
        check_page_size(header.page_size)?;
        let body = &encoded[newline + 1..];
        let expected = len_u64(header.pages.len()).saturating_mul(u64::from(header.page_size));
        if expected > MAX_COMMIT_BYTES {
            return Err(Error::invalid(format!(
                "a commit carries at most {MAX_COMMIT_BYTES} bytes of pages"
            )));
        }

        if len_u64(body.len()) != expected {
            return Err(Error::invalid(format!(
                "a commit of {} pages of {} bytes carries {} bytes",
                header.pages.len(),
                header.page_size,
                body.len()
            )));
        }

        let size = to_usize(header.page_size, "page size")?;
        let pages = header
            .pages
            .iter()
            .zip(body.chunks_exact(size))
            .map(|(number, data)| Page {
                number: *number,
                data: data.to_vec(),
            })
            .collect();
        let commit = Self {
            class: header.class,
            shard: header.shard,
            generation: header.generation,
            key: header.key,
            sequence: header.sequence,
            page_size: header.page_size,
            size_pages: header.size_pages,
            pages,
            alarm_at: header.alarm_at,
        };
        commit.validate()?;
        Ok(commit)
    }

    pub fn validate(&self) -> Result<()> {
        check_page_size(self.page_size)?;
        if self.key.is_empty() || self.key.len() > MAX_KEY_BYTES {
            return Err(Error::invalid(format!(
                "a durable key has 1 to {MAX_KEY_BYTES} bytes"
            )));
        }

        if self.sequence == 0 {
            return Err(Error::invalid("commit sequences start at 1"));
        }

        if self.size_pages == 0 {
            return Err(Error::invalid("a database holds at least one page"));
        }

        if self.page_bytes() > MAX_COMMIT_BYTES {
            return Err(Error::invalid(format!(
                "a commit carries at most {MAX_COMMIT_BYTES} bytes of pages"
            )));
        }

        let mut last = 0;
        for page in &self.pages {
            if page.number <= last || page.number > self.size_pages {
                return Err(Error::invalid(format!(
                    "page {} is out of order or past the database's {} pages",
                    page.number, self.size_pages
                )));
            }

            if len_u64(page.data.len()) != u64::from(self.page_size) {
                return Err(Error::invalid(format!(
                    "page {} is not {} bytes long",
                    page.number, self.page_size
                )));
            }

            last = page.number;
        }
        Ok(())
    }
}

fn check_page_size(page_size: u32) -> Result<()> {
    if !page_size.is_power_of_two() || !(MIN_PAGE_SIZE..=MAX_PAGE_SIZE).contains(&page_size) {
        return Err(Error::invalid(format!(
            "a page size is a power of two from {MIN_PAGE_SIZE} to {MAX_PAGE_SIZE}, not {page_size}"
        )));
    }
    Ok(())
}

// The worker's answer to a commit once it is durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Acknowledged {
    pub sequence: u64,
}

// The owner's claim that comes with a read of an object's database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectQuery {
    pub shard: u16,

    pub generation: u64,
}

// The owner's claim that comes with a read of a shard's alarms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AlarmQuery {
    pub class: DurableClassId,

    pub shard: u16,

    pub generation: u64,
}

// An object of a shard whose alarm is set, as the shard's replicas index it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct StoredAlarm {
    pub key: String,

    pub due_at: UnixMillis,
}

// The alarm a durable sandbox's storage holds as it opens, which its guest
// agent tells the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NotedAlarm {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm_at: Option<UnixMillis>,
}

// What the guest agent of a durable sandbox commits as: the key its sandbox
// holds, the key's shard, and the key's generation, which every commit
// carries and the replicas fence by.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SandboxSeat {
    pub class: DurableClassId,

    pub key: String,

    pub shard: u16,

    pub generation: u64,

    pub storage_mib: u32,
}

// The guest API path that lists a shard's alarms, under the guest API's
// prefix.
pub fn alarms_path(query: AlarmQuery) -> String {
    format!(
        "{STORAGE_ALARMS_PATH}?class={}&shard={}&generation={}",
        query.class, query.shard, query.generation
    )
}

// The guest API path that reads an object's database file, under the guest
// API's prefix. A key may hold any character, so it is percent-encoded.
pub fn object_path(class: DurableClassId, key: &str, query: ObjectQuery) -> String {
    object_route(STORAGE_OBJECTS_PATH, class, key, query)
}

// The guest API path that reads what the worker keeps of an object, without
// its database.
pub fn object_state_path(class: DurableClassId, key: &str, query: ObjectQuery) -> String {
    object_route(STORAGE_OBJECT_STATES_PATH, class, key, query)
}

fn object_route(prefix: &str, class: DurableClassId, key: &str, query: ObjectQuery) -> String {
    format!(
        "{prefix}/{class}/{}?shard={}&generation={}",
        utf8_percent_encode(key, KEY_ESCAPED),
        query.shard,
        query.generation
    )
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    const PAGE_SIZE: u32 = 4096;

    fn commit() -> Commit {
        Commit {
            class: DurableClassId::new(),
            shard: 7,
            generation: 3,
            key: "room-42".to_owned(),
            sequence: 1,
            page_size: PAGE_SIZE,
            size_pages: 4,
            pages: vec![
                Page {
                    number: 1,
                    data: vec![1; 4096],
                },
                Page {
                    number: 3,
                    data: vec![3; 4096],
                },
            ],
            alarm_at: Some(UnixMillis::from_ms(1_700_000_000_000)),
        }
    }

    #[test]
    fn test_a_commit_round_trips_with_raw_pages_after_its_header() -> Result {
        let commit = commit();
        let encoded = commit.encode()?;
        let newline = encoded
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or("no header line")?;
        assert_eq!(encoded.len() - newline - 1, 2 * 4096);
        assert_eq!(Commit::decode(&encoded)?, commit);
        Ok(())
    }

    #[test]
    fn test_a_commit_with_wrong_lengths_or_pages_is_refused() -> Result {
        let encoded = commit().encode()?;
        assert!(Commit::decode(&encoded[..encoded.len() - 1]).is_err());
        let mut longer = encoded.clone();
        longer.push(0);
        assert!(Commit::decode(&longer).is_err());
        assert!(Commit::decode(b"{}").is_err());

        let mut short = commit();
        short.pages[1].data.pop();
        assert!(short.encode().is_err());

        let mut unordered = commit();
        unordered.pages.swap(0, 1);
        assert!(unordered.encode().is_err());

        let mut past = commit();
        past.size_pages = 2;
        assert!(past.encode().is_err());

        let mut odd = commit();
        odd.page_size = 1000;
        assert!(odd.encode().is_err());

        let mut first = commit();
        first.sequence = 0;
        assert!(first.encode().is_err());

        let mut large = commit();
        large.size_pages = u32::MAX;
        large.pages = (1..=8193)
            .map(|number| Page {
                number,
                data: vec![0; 4096],
            })
            .collect();
        assert!(large.page_bytes() > MAX_COMMIT_BYTES);
        assert!(large.encode().is_err());
        Ok(())
    }

    #[test]
    fn test_an_object_path_names_the_class_key_and_owner() {
        let class = DurableClassId::new();
        assert_eq!(
            object_path(
                class,
                "room-42",
                ObjectQuery {
                    shard: 2,
                    generation: 9
                }
            ),
            format!("/storage/objects/{class}/room-42?shard=2&generation=9")
        );
        assert_eq!(
            object_path(
                class,
                "a b/ü?",
                ObjectQuery {
                    shard: 0,
                    generation: 1
                }
            ),
            format!("/storage/objects/{class}/a%20b%2F%C3%BC%3F?shard=0&generation=1")
        );
    }
}
