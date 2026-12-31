// The keys of a bucket in the order of their bytes, from a prefix on. A listing
// reads only the rows under its prefix, and a few of each common prefix.

use capsid_database::{Result, records};
use capsid_model::{
    BucketId,
    bucket::{ListQuery, Listing, Object},
};
use rusqlite::{Connection, params};

const PAGE_OBJECTS: &str = "
    SELECT record FROM bucket_objects
    WHERE bucket = ?1 AND object_key >= ?2
    ORDER BY object_key
    LIMIT ?3";

// The rows that a listing with a delimiter reads at a time. It leaves those of a
// common prefix behind once a page ends among them.
const DELIMITED_ROWS: u32 = 32;

// The common prefix that `key` falls under: what follows `prefix` up to and
// including the first delimiter.
fn common_prefix(key: &str, prefix: &str, delimiter: Option<&str>) -> Option<String> {
    let delimiter = delimiter?;
    let rest = key.strip_prefix(prefix)?;
    let end = rest.find(delimiter)? + delimiter.len();
    Some(format!("{prefix}{}", &rest[..end]))
}

// Where the keys after `key` begin.
fn following(key: &str) -> String {
    format!("{key}\0")
}

// Where the keys after all that start with `prefix` begin, unless there can be
// none. The order of UTF-8 bytes is that of the characters.
fn past(prefix: &str) -> Option<String> {
    let mut start = prefix.to_owned();
    while let Some(last) = start.pop() {
        if let Some(next) = (last..=char::MAX).nth(1) {
            start.push(next);
            return Some(start);
        }
    }
    None
}

pub(crate) fn list(
    connection: &Connection,
    bucket: BucketId,
    query: &ListQuery,
) -> Result<Listing> {
    let (prefix, delimiter) = (query.prefix.as_str(), query.delimiter.as_deref());
    let limit = query.limit();
    let rows = delimiter.map_or(limit + 1, |_| DELIMITED_ROWS);
    // A page that ended on a common prefix goes on after every key under it.
    let after = query.after.as_deref().unwrap_or_default();
    let mut skipping = common_prefix(after, prefix, delimiter);
    let first = match &skipping {
        Some(common) => past(common),
        None => Some(following(after)),
    };
    let mut start = first.map(|first| first.max(prefix.to_owned()));
    let mut listing = Listing::default();
    let mut entries = 0;
    let mut last = None;
    while let Some(from) = start {
        let page: Vec<Object> =
            records::list(connection, PAGE_OBJECTS, params![bucket, from, rows])?;
        let Some(end) = page.last().map(|object| object.key.clone()) else {
            break;
        };

        for object in page {
            if !object.key.starts_with(prefix) {
                return Ok(listing);
            }

            let common = common_prefix(&object.key, prefix, delimiter);
            if common.is_some() && common == skipping {
                continue;
            }

            if entries == limit {
                listing.next = last;
                return Ok(listing);
            }

            entries += 1;
            if let Some(common) = common {
                last = Some(common.clone());
                skipping = Some(common.clone());
                listing.prefixes.push(common);
            } else {
                last = Some(object.key.clone());
                listing.objects.push(object);
            }
        }

        start = match &skipping {
            Some(common) if end.starts_with(common.as_str()) => past(common),
            _ => Some(following(&end)),
        };
    }
    Ok(listing)
}
