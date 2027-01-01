use std::{array, fmt, time::Duration};

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    history::{Answer, Call, Disturbance, Operation, Outcome},
    line::Step,
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Model {
        // A key holds one value, or a list if something was added to it.
        Kv = "kv",
        // A key holds elements whose order doesn't matter.
        Set = "set",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Verdict {
        Pass = "pass",
        Violation = "violation",
        Inconclusive = "inconclusive",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum Kind {
        UnwrittenValue = "unwritten_value",
        RefusedWrite = "refused_write",
        EarlyRead = "early_read",
        DoubleSwap = "double_swap",
        StaleSwap = "stale_swap",
        StaleRead = "stale_read",
        LostWrite = "lost_write",
        MissingKey = "missing_key",
        BadPage = "bad_page",
        RepeatedElement = "repeated_element",
        Disagreement = "disagreement",
        NoOrder = "no_order",
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Counts {
    pub ok: usize,

    pub refused: usize,

    pub unknown: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub model: Model,

    pub verdict: Verdict,

    pub operations: Counts,

    pub keys: usize,

    // One of each kind.
    pub violations: Vec<Violation>,

    // Keys for which the search for an order took too long.
    pub undecided: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Violation {
    pub kind: Kind,

    // Nothing for the page of a range.
    pub key: Option<String>,

    // How many keys or pages have a violation of this kind.
    pub count: usize,

    // The operations that contradict each other, in the order of their starts.
    pub operations: Vec<Operation>,

    // What disturbed the database at that time.
    pub steps: Vec<Disturbance>,
}

impl Kind {
    fn title(self) -> &'static str {
        match self {
            Self::UnwrittenValue => "a value that nobody wrote",
            Self::RefusedWrite => "a refused write that took effect",
            Self::EarlyRead => "a value read before its write began",
            Self::DoubleSwap => "one value replaced twice",
            Self::StaleSwap => "a stale value replaced",
            Self::StaleRead => "a stale read",
            Self::LostWrite => "a lost write",
            Self::MissingKey => "a key missing in a range",
            Self::BadPage => "a wrong page",
            Self::RepeatedElement => "an element added twice",
            Self::Disagreement => "reads that disagree",
            Self::NoOrder => "answers that no order explains",
        }
    }

    fn explanation(self) -> &'static str {
        match self {
            Self::UnwrittenValue => "No write of this key had the value that was read.",
            Self::RefusedWrite => {
                "The database answered that this write hadn't happened, and later returned its value."
            }
            Self::EarlyRead => "The value was seen before its write had started.",
            Self::DoubleSwap => {
                "Both writes took effect on the condition that the key had the same value, which was written once."
            }
            Self::StaleSwap => {
                "The value that the last write replaced was no longer there when the write started."
            }
            Self::StaleRead => {
                "The value that the last read returned was replaced before the read started."
            }
            Self::LostWrite => "The write was over before the read that doesn't show it started.",
            Self::MissingKey => {
                "The key was written before the range was read, and nothing deleted it."
            }
            Self::BadPage => {
                "The keys of a page are in order, inside the bounds, and no more than the limit, and `next` comes after them."
            }
            Self::RepeatedElement => "The element was added once and is there twice.",
            Self::Disagreement => {
                "What the shorter read returned isn't in the longer one, or not in the same order."
            }
            Self::NoOrder => {
                "Some order of these operations should lead to every one of these answers, and none does."
            }
        }
    }
}

impl Report {
    fn undecided(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.undecided.is_empty() {
            return Ok(());
        }

        writeln!(
            formatter,
            "\nThe search for an order took too long for {} of the keys: {}.\nHistories with fewer operations on a key that is deleted are easier to check.",
            self.undecided.len(),
            self.undecided.join(", "),
        )
    }
}

impl fmt::Display for Report {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Counts {
            ok,
            refused,
            unknown,
        } = self.operations;
        writeln!(
            formatter,
            "{}: {} operations on {} keys, {ok} ok, {refused} refused, {unknown} unknown",
            self.verdict,
            ok + refused + unknown,
            self.keys,
        )?;
        for violation in &self.violations {
            write!(formatter, "\n{violation}")?;
        }

        if ok == 0 {
            writeln!(formatter, "\nNo operation succeeded.")?;
        }

        self.undecided(formatter)
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.kind.title())?;
        if let Some(key) = &self.key {
            write!(formatter, ": {key}")?;
        }

        if self.count > 1 {
            write!(formatter, " (and {} more)", self.count - 1)?;
        }

        writeln!(formatter, "\n")?;
        let rows: Vec<_> = self.operations.iter().map(row).collect();
        let widths: [usize; COLUMNS] = array::from_fn(|column| {
            rows.iter()
                .map(|row| row[column].chars().count())
                .max()
                .unwrap_or_default()
        });
        for (row, operation) in rows.iter().zip(&self.operations) {
            write!(formatter, "  ")?;
            for (cell, width) in row.iter().zip(widths) {
                write!(formatter, "{cell:<width$}  ")?;
            }

            writeln!(formatter, "line {}", operation.line)?;
        }

        writeln!(formatter, "\n{}", self.kind.explanation())?;
        for disturbance in &self.steps {
            writeln!(formatter, "{disturbance}")?;
        }
        Ok(())
    }
}

impl fmt::Display for Disturbance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Step {
            step,
            kind,
            target,
            hit,
        } = &self.step;
        write!(formatter, "At the time: step {step}, {kind} of {target}")?;
        if let Some(hit) = hit {
            write!(formatter, " ({hit})")?;
        }

        write!(formatter, ", from {}", seconds(self.start))?;
        match self.stop {
            Some(stop) => write!(formatter, " to {}", seconds(stop)),
            None => Ok(()),
        }
    }
}

const COLUMNS: usize = 5;

// How much of an operation or its answer is shown; the line of the history has
// the rest.
const SHOWN_CHARS: usize = 100;

fn row(operation: &Operation) -> [String; COLUMNS] {
    let end = operation.end.map_or_default(seconds);
    [
        format!("{}–{end}", seconds(operation.start)),
        format!("process {}", operation.process),
        operation.node.clone().unwrap_or_default(),
        shortened(call(&operation.call)),
        shortened(outcome(&operation.outcome)),
    ]
}

// Leaves out the middle of a long text.
fn shortened(text: String) -> String {
    let characters: Vec<_> = text.chars().collect();
    if characters.len() <= SHOWN_CHARS {
        return text;
    }

    let (start, _) = characters.split_at(SHOWN_CHARS / 2);
    let (_, end) = characters.split_at(characters.len() - SHOWN_CHARS / 2);
    format!(
        "{} … {}",
        start.iter().collect::<String>(),
        end.iter().collect::<String>()
    )
}

fn call(call: &Call) -> String {
    match call {
        Call::Read { .. } => "read".to_owned(),
        Call::Write { value, .. } => format!("write {value}"),
        Call::Swap { from, to, .. } => {
            let [from, to] = [from, to].map(|side| value(side.as_deref()));
            format!("cas {from} to {to}")
        }
        Call::Delete { .. } => "delete".to_owned(),
        Call::Range { from, to, limit } => format!("range {from} to {to}, at most {limit}"),
        Call::Add { element, .. } => format!("add {element}"),
    }
}

fn outcome(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Unknown => "unknown".to_owned(),
        Outcome::Refused { current: None } => "refused".to_owned(),
        Outcome::Refused { current } => format!("refused, {}", value(current.as_deref())),
        Outcome::Ok { answer: None } => "ok".to_owned(),
        Outcome::Ok {
            answer: Some(Answer::Value(read)),
        } => value(read.as_deref()).to_owned(),
        Outcome::Ok {
            answer: Some(Answer::Elements(elements)),
        } => format!("[{}]", elements.join(", ")),
        Outcome::Ok {
            answer: Some(Answer::Page(page)),
        } => {
            let items: Vec<_> = page
                .items
                .iter()
                .map(|item| format!("{}={}", item.key, item.value))
                .collect();
            let next = page
                .next
                .as_ref()
                .map_or_default(|next| format!(", then {next}"));
            format!("[{}]{next}", items.join(", "))
        }
    }
}

fn value(value: Option<&str>) -> &str {
    value.unwrap_or("absent")
}

fn seconds(time: u64) -> String {
    let time = Duration::from_nanos(time);
    format!("{}.{:03}", time.as_secs(), time.subsec_millis())
}
