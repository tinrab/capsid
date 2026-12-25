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
