use std::{collections::BTreeMap, num::ParseIntError, ops::RangeInclusive, time::Duration};

use capsid_core::{
    millis,
    units::{DAY_MS, HOUR_MS, MINUTE_MS, SECOND_MS},
};
use capsid_error::{Error, Result};
use capsid_model::{cluster::Labels, time::UnixMillis, workload::Expectation};
use capsid_protocol::fs::MAX_MODE;
use serde_json::Value;

const MILLISECOND_MS: u64 = 1;

// Longest suffixes first, so `ms` is not read as minutes.
pub(crate) const UNITS: [(&str, u64); 5] = [
    ("ms", MILLISECOND_MS),
    ("s", SECOND_MS),
    ("m", MINUTE_MS),
    ("h", HOUR_MS),
    ("d", DAY_MS),
];

// A duration with a unit, such as 500ms, 30s, 5m, 2h, or 7d. The result
// is whole milliseconds that fit a `u64`, so `capsid_core::millis` turns it
// back without saturating.
pub(crate) fn duration(value: &str) -> Result<Duration> {
    let invalid = || {
        Error::invalid(format!(
            "invalid duration {value:?}: a duration is a whole number with a unit, ms, s, m, h, or d, such as 30s"
        ))
    };
    let (number, unit) = UNITS
        .into_iter()
        .find_map(|(unit, ms)| value.strip_suffix(unit).map(|number| (number, ms)))
        .ok_or_else(invalid)?;
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }

    number
        .parse::<u64>()
        .ok()
        .and_then(|number| number.checked_mul(unit))
        .map(Duration::from_millis)
        .ok_or_else(invalid)
}

// An argument of a function, or a message to one.
pub(crate) fn json(text: &str) -> Result<Value> {
    serde_json::from_str(text).map_err(|error| {
        Error::invalid(format!("{text} is not JSON; quote text as '\"{text}\"'")).with_source(error)
    })
}

// Permission bits in octal, as chmod(1) takes them: `640` or `0640`.
pub(crate) fn mode(value: &str) -> Result<u32> {
    u32::from_str_radix(value, 8)
        .ok()
        .filter(|mode| *mode <= MAX_MODE && value.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(|| {
            Error::invalid(format!(
                "invalid mode {value:?}: a mode is octal permission bits, such as 640 or 4755"
            ))
        })
}

// When a span such as `--since 2h` began, in milliseconds; one longer than the
// epoch reads from its start.
pub(crate) fn since(span: Duration) -> u64 {
    UnixMillis::now().as_ms().saturating_sub(millis(span))
}

// Whole seconds of a duration flag, within `range`.
pub(crate) fn seconds(duration: Duration, flag: &str, range: RangeInclusive<u64>) -> Result<u64> {
    let seconds = duration.as_secs();
    if duration.subsec_nanos() != 0 || !range.contains(&seconds) {
        return Err(Error::invalid(format!(
            "{flag} is whole seconds from {}s to {}s",
            range.start(),
            range.end()
        )));
    }
    Ok(seconds)
}

// `NAME=VALUE`, split at the first `=`.
pub(crate) fn pair<'a>(value: &'a str, flag: &str, form: &str) -> Result<(&'a str, &'a str)> {
    value
        .split_once('=')
        .ok_or_else(|| Error::invalid(format!("{flag} expects {form}")))
}

// Repeated `NAME=VALUE` flags, each name once.
pub(crate) fn pairs<T>(
    flag: &str,
    form: &str,
    values: Vec<String>,
    parse: impl Fn(&str) -> Result<T>,
) -> Result<BTreeMap<String, T>> {
    let mut parsed = BTreeMap::new();
    for value in values {
        let (name, value) = pair(&value, flag, form)?;
        if parsed.insert(name.to_owned(), parse(value)?).is_some() {
            return Err(Error::invalid(format!("{flag} names {name} twice")));
        }
    }
    Ok(parsed)
}

// Repeated `NAME=VALUE` flags whose values are any text.
pub(crate) fn variables(flag: &str, values: Vec<String>) -> Result<BTreeMap<String, String>> {
    pairs(flag, "NAME=VALUE", values, |value| Ok(value.to_owned()))
}

// What `deploy --expect` takes: `new`, or a generation.
pub(crate) fn expectation(value: &str) -> Result<Expectation> {
    if value == "new" {
        return Ok(Expectation::New);
    }

    value
        .parse()
        .map(|generation| Expectation::Generation { generation })
        .map_err(|error: ParseIntError| {
            Error::invalid("expected `new` or a workload generation").with_source(error)
        })
}

// A label or taint as KEY=VALUE; `Labels::from_pairs` refuses a key given
// twice.
pub(crate) fn label(assignment: &str) -> Result<(String, String)> {
    let (key, value) = assignment
        .split_once('=')
        .ok_or_else(|| Error::invalid("expected KEY=VALUE"))?;
    Labels::try_from(BTreeMap::from([(key.to_owned(), value.to_owned())]))?;
    Ok((key.to_owned(), value.to_owned()))
}

// A label or taint to set as KEY=VALUE, or to remove as `KEY-`.
pub(crate) fn mark(change: &str) -> Result<(String, Option<String>)> {
    if change.contains('=') {
        let (key, value) = label(change)?;
        return Ok((key, Some(value)));
    }

    change
        .strip_suffix('-')
        .filter(|key| !key.is_empty())
        .map(|key| (key.to_owned(), None))
        .ok_or_else(|| Error::invalid("expected KEY=VALUE, or KEY- to remove it"))
}

// A request rate, or `none` to remove it.
#[derive(Clone, Copy)]
pub(crate) struct Rate(pub(crate) Option<u32>);

pub(crate) fn rate(value: &str) -> Result<Rate> {
    match value {
        "none" => Ok(Rate(None)),
        value => value.parse().map(|rate| Rate(Some(rate))).map_err(|error| {
            Error::invalid("a rate is a number of requests a minute, or none").with_source(error)
        }),
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_mark_is_set_or_removed() -> Result {
        assert_eq!(mark("a-=b-")?, ("a-".to_owned(), Some("b-".to_owned())));
        assert_eq!(mark("zone-")?, ("zone".to_owned(), None));
        for change in ["zone", "-", "zone=", "=a", ""] {
            assert!(mark(change).is_err(), "{change}");
        }
        Ok(())
    }

    #[test]
    fn test_durations_take_a_unit() -> Result {
        assert_eq!(duration("500ms")?, Duration::from_millis(500));
        assert_eq!(duration("30s")?, Duration::from_secs(30));
        assert_eq!(duration("5m")?, Duration::from_secs(300));
        assert_eq!(duration("2h")?, Duration::from_secs(7200));
        assert_eq!(duration("7d")?, Duration::from_hours(168));
        for value in [
            "",
            "30",
            "s",
            "-1s",
            "+1s",
            "1.5s",
            "1w",
            "18446744073709551615d",
        ] {
            assert!(duration(value).is_err(), "{value}");
        }
        Ok(())
    }

    #[test]
    fn test_modes_are_octal_permission_bits() -> Result {
        assert_eq!(mode("640")?, 0o640);
        assert_eq!(mode("0755")?, 0o755);
        assert_eq!(mode("4755")?, 0o4755);
        for value in ["", "+640", "-1", "8", "rwx", "17777"] {
            assert!(mode(value).is_err(), "{value}");
        }
        Ok(())
    }

    #[test]
    fn test_pairs_refuse_a_name_given_twice() -> Result {
        let values = vec!["A=1".to_owned(), "B=2".to_owned()];
        let parsed = pairs("--env", "NAME=VALUE", values, |value| Ok(value.to_owned()))?;
        assert_eq!(parsed.len(), 2);
        let values = vec!["A=1".to_owned(), "A=2".to_owned()];
        assert!(pairs("--env", "NAME=VALUE", values, |value| Ok(value.to_owned())).is_err());
        assert!(pairs("--env", "NAME=VALUE", vec!["A".to_owned()], |_| Ok(())).is_err());
        Ok(())
    }
}
