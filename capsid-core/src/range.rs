use std::{error::Error, fmt, ops::RangeInclusive};

use crate::error::{Categorized, Category};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutOfRange {
    name: &'static str,

    start: String,

    end: String,
}

// Checks that `value` lies within `range`, both ends included; the error names
// the field and the bounds.
pub fn check<T: PartialOrd + fmt::Display>(
    name: &'static str,
    value: T,
    range: RangeInclusive<T>,
) -> Result<(), OutOfRange> {
    if range.contains(&value) {
        return Ok(());
    }

    Err(OutOfRange {
        name,
        start: range.start().to_string(),
        end: range.end().to_string(),
    })
}

impl fmt::Display for OutOfRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} must be between {} and {}",
            self.name, self.start, self.end
        )
    }
}

impl Error for OutOfRange {}

impl Categorized for OutOfRange {
    fn category(&self) -> Category {
        Category::InvalidInput
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_both_ends_are_included() {
        assert_eq!(check("count", 1, 1..=3), Ok(()));
        assert_eq!(check("count", 3, 1..=3), Ok(()));
    }

    #[test]
    fn test_an_outside_value_names_the_field_and_bounds() {
        assert_eq!(
            check("interval_ms", 99_u64, 100..=60_000)
                .err()
                .map(|error| error.to_string()),
            Some("interval_ms must be between 100 and 60000".to_owned())
        );
    }
}
