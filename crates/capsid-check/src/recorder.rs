use std::{
    fs::File,
    io::{self, BufWriter, Write as _},
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

use capsid_core::sync::lock;
use capsid_history::{Answer, Call, Function, Line, Process, Stage, Step};
use serde_json::Value;

use crate::{
    contract::Outcome,
    error::{Error, Result},
};

// Writes the history, each line with a time that no later line is before.
pub(crate) struct Recorder {
    start: Instant,

    inner: Mutex<Inner>,
}

struct Inner {
    file: BufWriter<File>,

    processes: u64,
}

impl Recorder {
    pub(crate) fn create(path: &Path) -> Result<Self> {
        Ok(Self {
            start: Instant::now(),
            inner: Mutex::new(Inner {
                file: BufWriter::new(File::create(path)?),
                processes: 0,
            }),
        })
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }

    // The number of a client that has no operation under way.
    pub(crate) fn process(&self) -> u64 {
        let mut inner = lock(&self.inner);
        inner.processes += 1;
        inner.processes
    }

    pub(crate) fn ask(&self, process: u64, node: &str, call: &Call) -> Result<Duration> {
        self.write(Line {
            time: 0,
            stage: Stage::Invoke,
            process: Process::Client(process),
            function: call.function(),
            key: call.key().map(str::to_owned),
            value: call.argument(),
            node: Some(node.to_owned()),
            error: None,
        })
    }

    // `current` is the value that kept a `cas` from taking effect.
    pub(crate) fn answer(
        &self,
        process: u64,
        node: &str,
        call: &Call,
        outcome: &Outcome,
        current: Option<&str>,
    ) -> Result<()> {
        self.write(Line {
            time: 0,
            stage: outcome.stage,
            process: Process::Client(process),
            function: call.function(),
            key: call.key().map(str::to_owned),
            value: match &outcome.answer {
                Some(answer) => value(answer),
                None => current.into(),
            },
            node: Some(node.to_owned()),
            error: outcome.error.clone(),
        })?;
        Ok(())
    }

    pub(crate) fn step(&self, function: Function, step: &Step) -> Result<Duration> {
        self.write(Line {
            time: 0,
            stage: Stage::Info,
            process: Process::NEMESIS,
            function,
            key: None,
            value: serde_json::json!(step),
            node: None,
            error: None,
        })
    }

    // The time is taken while the file is held, so the lines are in order.
    fn write(&self, mut line: Line) -> Result<Duration> {
        let mut inner = lock(&self.inner);
        let time = self.elapsed();
        line.time = u64::try_from(time.as_nanos())
            .map_err(|error| Error::internal("the run took too long").with_source(error))?;
        serde_json::to_writer(&mut inner.file, &line).map_err(io::Error::from)?;
        inner.file.write_all(b"\n")?;
        Ok(time)
    }

    pub(crate) fn finish(&self) -> Result<()> {
        lock(&self.inner).file.flush()?;
        Ok(())
    }
}

fn value(answer: &Answer) -> Value {
    match answer {
        Answer::Value(value) => value.as_deref().into(),
        Answer::Elements(elements) => elements.as_slice().into(),
        Answer::Page(page) => serde_json::json!({ "items": page.items, "next": page.next }),
    }
}
