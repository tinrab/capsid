use std::{error::Error as StdError, fmt};

const MAX_DEPTH: usize = 16;

pub trait ErrorReport {
    fn report(&self) -> Report<'_, Self>;
}

impl<E: StdError + ?Sized> ErrorReport for E {
    fn report(&self) -> Report<'_, Self> {
        Report(self)
    }
}

pub struct Report<'a, E: ?Sized>(&'a E);

impl<E: StdError + ?Sized> Report<'_, E> {
    pub fn truncated(&self, max_chars: usize) -> String {
        truncate(&self.to_string(), max_chars)
    }
}

// Text that crosses a process or wire boundary is bounded by characters so the
// cut never splits a UTF-8 sequence.
pub fn truncate(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

impl<E: StdError + ?Sized> fmt::Display for Report<'_, E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut previous = self.0.to_string();
        formatter.write_str(&previous)?;
        let mut source = self.0.source();
        for _ in 0..MAX_DEPTH {
            let Some(error) = source else {
                break;
            };
            let text = error.to_string();
            // Some errors print their source in their own message too.
            let repeated = previous == text || previous.ends_with(&format!(": {text}"));
            if !text.is_empty() && !repeated {
                write!(formatter, ": {text}")?;
            }

            previous = text;
            source = error.source();
        }
        Ok(())
    }
}
