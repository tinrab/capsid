use std::{
    collections::{HashMap, HashSet},
    io::BufRead,
};

use capsid_core::truncate;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{
    error::{Error, Result},
    line::{Function, Line, Process, Stage, Step},
};

// How much of a value an error shows.
const MAX_VALUE_CHARS: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "f", rename_all = "snake_case", deny_unknown_fields)]
pub enum Call {
    Read {
        key: String,
    },
    Write {
        key: String,
        value: String,
    },
    // A write that takes effect only if the key has the value `from`. Without
    // `to`, it deletes the key.
    #[serde(rename = "cas")]
    Swap {
        key: String,
        from: Option<String>,
        to: Option<String>,
    },
    Delete {
        key: String,
    },
    // The keys from `from` on, without `to`.
    Range {
        from: String,
        to: String,
        limit: usize,
    },
    // Adds an element to the key's list or set.
    Add {
        key: String,
        element: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    // A key's value, or nothing if the key is absent.
    Value(Option<String>),
    // What a list or a set holds.
    Elements(Vec<String>),
    Page(Page),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub items: Vec<Item>,

    // The first key that the limit left out.
    pub next: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Item {
    pub key: String,

    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    Ok {
        // Nothing for a write.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        answer: Option<Answer>,
    },
    // `current` is the value that kept a `cas` from taking effect.
    Refused {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        current: Option<String>,
    },
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Operation {
    pub process: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,

    pub call: Call,

    pub outcome: Outcome,

    pub start: u64,

    // Missing while nobody knows whether it took effect, which it may at any
    // later time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,

    // The line in which it began.
    pub line: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Disturbance {
    pub step: Step,

    pub start: u64,

    // Missing if it lasted until the end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<u64>,
}

#[derive(Default)]
pub struct History {
    pub operations: Vec<Operation>,

    pub disturbances: Vec<Disturbance>,
}

impl Call {
    pub fn function(&self) -> Function {
        match self {
            Self::Read { .. } => Function::Read,
            Self::Write { .. } => Function::Write,
            Self::Swap { .. } => Function::Swap,
            Self::Delete { .. } => Function::Delete,
            Self::Range { .. } => Function::Range,
            Self::Add { .. } => Function::Add,
        }
    }

    // The key, unless it is a range.
    pub fn key(&self) -> Option<&str> {
        match self {
            Self::Read { key }
            | Self::Write { key, .. }
            | Self::Swap { key, .. }
            | Self::Delete { key }
            | Self::Add { key, .. } => Some(key),
            Self::Range { .. } => None,
        }
    }

    // What it writes, which no other write of the key does.
    pub(crate) fn written(&self) -> Option<&str> {
        match self {
            Self::Write { value, .. } => Some(value),
            Self::Swap { to, .. } => to.as_deref(),
            Self::Add { element, .. } => Some(element),
            Self::Read { .. } | Self::Delete { .. } | Self::Range { .. } => None,
        }
    }

    // Whether its key holds what is added to it instead of one value, if the
    // call says so.
    fn grows(&self) -> Option<bool> {
        match self {
            Self::Add { .. } => Some(true),
            Self::Write { .. } | Self::Swap { .. } | Self::Delete { .. } => Some(false),
            Self::Read { .. } | Self::Range { .. } => None,
        }
    }

    // The `value` of its first line.
    pub fn argument(&self) -> Value {
        match self {
            Self::Read { .. } | Self::Delete { .. } => Value::Null,
            Self::Write { value, .. } => value.as_str().into(),
            Self::Swap { from, to, .. } => serde_json::json!([from, to]),
            Self::Range { from, to, limit } => {
                serde_json::json!({ "from": from, "to": to, "limit": limit })
            }
            Self::Add { element, .. } => element.as_str().into(),
        }
    }

    fn from_line(line: &Line) -> Result<Self> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Bounds {
            from: String,

            to: String,

            limit: usize,
        }

        let key = || {
            line.key
                .clone()
                .ok_or_else(|| Error::invalid(format!("a {} names its key", line.function)))
        };
        let value = &line.value;
        Ok(match line.function {
            Function::Read => Self::Read { key: key()? },
            Function::Write => Self::Write {
                key: key()?,
                value: parse(value)?,
            },
            Function::Swap => {
                let (from, to) = parse(value)?;
                Self::Swap {
                    key: key()?,
                    from,
                    to,
                }
            }
            Function::Delete => Self::Delete { key: key()? },
            Function::Range => {
                let Bounds { from, to, limit } = parse(value)?;
                Self::Range { from, to, limit }
            }
            Function::Add => Self::Add {
                key: key()?,
                element: parse(value)?,
            },
            Function::Start | Function::Stop => {
                return Err(Error::invalid("only the nemesis starts and stops a step"));
            }
        })
    }
}

impl Answer {
    // The same of the key that was read. An absent one can be either.
    fn grows(&self) -> Option<bool> {
        match self {
            Self::Elements(_) => Some(true),
            Self::Value(Some(_)) => Some(false),
            Self::Value(None) | Self::Page(_) => None,
        }
    }
}

// The keys of a history, with whether each holds what is added to it.
#[derive(Default)]
struct Shapes(HashMap<String, bool>);

impl Shapes {
    // The check knows one kind of operations for each key, and would pass over
    // the others.
    fn keep(&mut self, line: usize, key: Option<&str>, grows: Option<bool>) -> Result<()> {
        let (Some(key), Some(grows)) = (key, grows) else {
            return Ok(());
        };
        if *self.0.entry(key.to_owned()).or_insert(grows) != grows {
            return Err(Error::line(
                line,
                format!("{key:?} holds either one value or what is added to it, and not both"),
            ));
        }
        Ok(())
    }
}

impl History {
    pub fn read(lines: impl BufRead) -> Result<Self> {
        let mut history = Self::default();
        let mut open: HashMap<u64, usize> = HashMap::new();
        let mut retired = HashSet::new();
        let mut written: HashSet<(String, String)> = HashSet::new();
        let mut shapes = Shapes::default();
        let mut now = 0;
        for (index, line) in lines.lines().enumerate() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }

            let number = index + 1;
            let line: Line = serde_json::from_str(&line).map_err(|error| {
                Error::line(number, "it isn't a line of a history").with_source(error)
            })?;
            if line.time < now {
                return Err(Error::line(number, "its time is before the last line's"));
            }

            now = line.time;
            let Process::Client(process) = line.process else {
                history.disturb(line, number)?;
                continue;
            };
            if line.stage == Stage::Invoke {
                if retired.contains(&process) {
                    return Err(Error::line(
                        number,
                        format!(
                            "process {process} has an operation of which nobody knows the outcome, so its client takes a new number"
                        ),
                    ));
                }

                let call = Call::from_line(&line).map_err(|error| {
                    Error::line(number, "it doesn't say what the operation is").with_source(error)
                })?;
                shapes.keep(number, call.key(), call.grows())?;
                if let (Some(key), Some(value)) = (call.key(), call.written())
                    && !written.insert((key.to_owned(), value.to_owned()))
                {
                    return Err(Error::line(
                        number,
                        format!(
                            "{value:?} was written to {key:?} before, and each value is written once"
                        ),
                    ));
                }

                if open.insert(process, history.operations.len()).is_some() {
                    return Err(Error::line(
                        number,
                        format!("process {process} has another operation under way"),
                    ));
                }

                history.operations.push(Operation {
                    process,
                    node: line.node,
                    call,
                    outcome: Outcome::Unknown,
                    start: line.time,
                    end: None,
                    line: number,
                });
                continue;
            }

            let operation = open
                .remove(&process)
                .map(|index| &mut history.operations[index])
                .filter(|operation| operation.call.function() == line.function)
                .ok_or_else(|| {
                    Error::line(
                        number,
                        format!("process {process} has no {} under way", line.function),
                    )
                })?;
            let outcome = operation.finish(&line).map_err(|error| {
                Error::line(number, "it doesn't say how the operation ended").with_source(error)
            })?;
            if let Outcome::Ok {
                answer: Some(answer),
            } = &outcome
            {
                shapes.keep(number, operation.call.key(), answer.grows())?;
            }

            match outcome {
                Outcome::Unknown => {
                    retired.insert(process);
                }
                outcome => {
                    operation.outcome = outcome;
                    operation.end = Some(line.time);
                }
            }
        }
        Ok(history)
    }

    fn disturb(&mut self, line: Line, number: usize) -> Result<()> {
        let step: Step = serde_json::from_value(line.value)
            .map_err(|error| Error::line(number, "it isn't a step of a test").with_source(error))?;
        match line.function {
            Function::Start => self.disturbances.push(Disturbance {
                step,
                start: line.time,
                stop: None,
            }),
            Function::Stop => {
                for started in &mut self.disturbances {
                    if started.step.step == step.step && started.stop.is_none() {
                        started.stop = Some(line.time);
                    }
                }
            }
            _ => {
                return Err(Error::line(
                    number,
                    "the nemesis only starts and stops steps",
                ));
            }
        }
        Ok(())
    }
}

impl Operation {
    // The outcome that the operation's last line has.
    fn finish(&self, line: &Line) -> Result<Outcome> {
        let value = &line.value;
        Ok(match line.stage {
            Stage::Invoke | Stage::Info => Outcome::Unknown,
            Stage::Fail => Outcome::Refused {
                current: match self.call {
                    Call::Swap { .. } => parse(value)?,
                    _ => None,
                },
            },
            Stage::Ok => Outcome::Ok {
                answer: match self.call {
                    Call::Read { .. } if value.is_array() => Some(Answer::Elements(parse(value)?)),
                    Call::Read { .. } => Some(Answer::Value(parse(value)?)),
                    Call::Range { .. } => Some(Answer::Page(parse(value)?)),
                    _ => None,
                },
            },
        })
    }
}

fn parse<T: DeserializeOwned>(value: &Value) -> Result<T> {
    T::deserialize(value).map_err(|error| {
        let value = value.to_string();
        Error::invalid(format!(
            "its value {} has another form",
            truncate(&value, MAX_VALUE_CHARS)
        ))
        .with_source(error)
    })
}
