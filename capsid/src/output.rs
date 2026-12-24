use std::{
    collections::BTreeMap,
    error::{self, Error as StdError},
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    iter,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{ProjectId, RequestId, api::route, project::Project, time::UnixMillis};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::cli::parse;

#[derive(Debug)]
struct ClosedStdout;

impl fmt::Display for ClosedStdout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("stdout closed")
    }
}

impl StdError for ClosedStdout {}

pub(crate) struct Sink<W>(W);

pub(crate) fn stdout() -> Sink<io::Stdout> {
    Sink(io::stdout())
}

pub(crate) fn print_json(value: &impl Serialize) -> io::Result<()> {
    json(&mut stdout().lock(), value, true)
}

// How a command prints: JSON on stdout with `--json`, and otherwise text for a
// reader, with progress on stderr.
#[derive(Clone, Copy)]
pub(crate) struct Output {
    pub(crate) json: bool,
}

impl Output {
    pub(crate) fn show(
        self,
        value: &impl Serialize,
        text: impl FnOnce(&mut Sink<io::StdoutLock<'static>>) -> io::Result<()>,
    ) -> io::Result<()> {
        if self.json {
            print_json(value)
        } else {
            text(&mut stdout().lock())
        }
    }

    // Prints a record as JSON with `--json`, and otherwise one line for a
    // reader, such as the name of what changed.
    pub(crate) fn line(self, value: &impl Serialize, line: impl fmt::Display) -> io::Result<()> {
        self.show(value, |out| writeln!(out, "{line}"))
    }

    // Says where a command wrote `what`.
    pub(crate) fn written(self, what: &str, path: &Path) -> io::Result<()> {
        self.line(
            &Written { path },
            format_args!("{what} written to {}", path.display()),
        )
    }

    // Prints a record as JSON with `--json`, and otherwise as indented
    // `field: value` lines for a reader.
    pub(crate) fn describe(self, value: &impl Serialize) -> io::Result<()> {
        if self.json {
            return print_json(value);
        }

        let value = serde_json::to_value(value)?;
        write_value(&mut stdout().lock(), &value, 0)
    }

    pub(crate) fn table(self, value: &impl Serialize, table: Table) -> io::Result<()> {
        if self.json {
            return print_json(value);
        }

        table.write(&mut stdout().lock())
    }

    // Progress on stderr, which --json suppresses.
    pub(crate) fn progress(self, message: impl fmt::Display) {
        if !self.json {
            eprintln!("{message}");
        }
    }

    // `details` names what the request acts on and may be empty.
    pub(crate) fn announce(self, what: &str, id: RequestId, details: &str) {
        if details.is_empty() {
            self.progress(format_args!("{what} request {id}"));
        } else {
            self.progress(format_args!("{what} request {id} {details}"));
        }
    }
}

#[derive(Serialize)]
struct Written<'a> {
    path: &'a Path,
}

fn write_value(out: &mut impl Write, value: &Value, indent: usize) -> io::Result<()> {
    match value {
        Value::Object(fields) => write_fields(out, fields, indent),
        Value::Array(items) => write_items(out, items, indent),
        scalar => writeln!(out, "{:indent$}{}", "", inline(scalar)),
    }
}

fn write_fields(
    out: &mut impl Write,
    fields: &Map<String, Value>,
    indent: usize,
) -> io::Result<()> {
    for (key, value) in fields {
        if nested(value) {
            writeln!(out, "{:indent$}{key}:", "")?;
            write_value(out, value, indent + 2)?;
        } else {
            writeln!(out, "{:indent$}{key}: {}", "", inline(value))?;
        }
    }
    Ok(())
}

fn write_items(out: &mut impl Write, items: &[Value], indent: usize) -> io::Result<()> {
    for item in items {
        if nested(item) {
            writeln!(out, "{:indent$}-", "")?;
            write_value(out, item, indent + 2)?;
        } else {
            writeln!(out, "{:indent$}- {}", "", inline(item))?;
        }
    }
    Ok(())
}

fn nested(value: &Value) -> bool {
    match value {
        Value::Object(fields) => !fields.is_empty(),
        Value::Array(items) => items.iter().any(|item| item.is_object() || item.is_array()),
        _ => false,
    }
}

fn inline(value: &Value) -> String {
    match value {
        Value::Null => "-".to_owned(),
        Value::String(text) => text.clone(),
        Value::Array(items) if items.is_empty() => "none".to_owned(),
        Value::Array(items) => items.iter().map(inline).collect::<Vec<_>>().join(", "),
        Value::Object(_) => "none".to_owned(),
        scalar => scalar.to_string(),
    }
}

// A cell whose value may be missing.
pub(crate) fn or_dash(value: Option<impl fmt::Display>) -> String {
    value.map_or_else(|| "-".to_owned(), |value| value.to_string())
}

// A cell with several values, which may have none.
pub(crate) fn joined(values: impl IntoIterator<Item = impl fmt::Display>) -> String {
    let values: Vec<String> = values.into_iter().map(|value| value.to_string()).collect();
    or_dash((!values.is_empty()).then(|| values.join(",")))
}

// A length of time in a table, as the flag that sets it takes it: a whole
// number of the largest unit that fits.
pub(crate) fn span(ms: u64) -> String {
    let (unit, length) = parse::UNITS
        .into_iter()
        .rev()
        .find(|(_, length)| ms.is_multiple_of(*length))
        .unwrap_or(("ms", 1));
    format!("{}{unit}", ms / length)
}

// A time that passed, in the largest unit that it fills.
pub(crate) fn elapsed(from: UnixMillis, to: UnixMillis) -> String {
    let ms = millis(to.duration_since(from));
    let (unit, length) = parse::UNITS
        .into_iter()
        .rev()
        .find(|(_, length)| ms >= *length)
        .unwrap_or(("ms", 1));
    format!("{}{unit}", ms / length)
}

// Tab-separated rows under a header. A listing across every project starts
// each row with the project's path.
pub(crate) struct Table {
    header: String,

    rows: Vec<String>,

    projects: Option<BTreeMap<ProjectId, String>>,
}

impl Table {
    pub(crate) fn new(columns: &str) -> Self {
        Self {
            header: columns.to_owned(),
            rows: Vec::new(),
            projects: None,
        }
    }

    // A table of records that each belong to a project; it has a PROJECT
    // column when the client lists every project.
    pub(crate) async fn listing(client: &Client, columns: &str) -> Result<Self> {
        if !client.lists_all_projects() {
            return Ok(Self::new(columns));
        }

        let projects: Vec<Project> = client.get(route::PROJECTS).await?;
        Ok(Self {
            header: format!("PROJECT\t{columns}"),
            rows: Vec::new(),
            projects: Some(
                projects
                    .into_iter()
                    .map(|project| (project.id, project.path))
                    .collect(),
            ),
        })
    }

    pub(crate) fn write(&self, out: &mut impl Write) -> io::Result<()> {
        writeln!(out, "{}", self.header)?;
        for row in &self.rows {
            writeln!(out, "{row}")?;
        }
        Ok(())
    }

    // The columns padded with spaces, for a screen that is drawn again.
    pub(crate) fn aligned(&self) -> String {
        let lines: Vec<Vec<&str>> = iter::once(&self.header)
            .chain(&self.rows)
            .map(|line| line.split('\t').collect())
            .collect();
        let mut widths = Vec::new();
        for line in &lines {
            widths.resize(widths.len().max(line.len()), 0);
            for (width, cell) in widths.iter_mut().zip(line) {
                *width = cell.chars().count().max(*width);
            }
        }

        let mut text = String::new();
        for line in lines {
            let padded: Vec<String> = line
                .iter()
                .zip(&widths)
                .map(|(cell, width)| format!("{cell:width$}"))
                .collect();
            text.push_str(padded.join("  ").trim_end());
            text.push('\n');
        }
        text
    }

    pub(crate) fn row(&mut self, cells: fmt::Arguments<'_>) {
        self.rows.push(cells.to_string());
    }

    pub(crate) fn project_row(&mut self, project: ProjectId, cells: fmt::Arguments<'_>) {
        let row = match &self.projects {
            Some(names) => match names.get(&project) {
                Some(name) => format!("{name}\t{cells}"),
                None => format!("{project}\t{cells}"),
            },
            None => cells.to_string(),
        };
        self.rows.push(row);
    }
}

pub(crate) struct JsonFile {
    path: PathBuf,

    file: File,

    published: bool,
}

impl JsonFile {
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        Ok(Self {
            path: path.to_owned(),
            file,
            published: false,
        })
    }

    pub(crate) fn publish(mut self, value: &impl Serialize) -> io::Result<()> {
        json(&mut self.file, value, true)?;
        self.file.sync_all()?;
        File::open(
            self.path
                .parent()
                .filter(|v| !v.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new(".")),
        )?
        .sync_all()?;
        self.published = true;
        Ok(())
    }
}

impl Drop for JsonFile {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) fn json(
    writer: &mut impl Write,
    value: &impl Serialize,
    pretty: bool,
) -> io::Result<()> {
    // Keep codec errors separate from sink errors. serde_json's source chain
    // skips custom io::Error markers when it writes directly into a sink.
    let bytes = if pretty {
        serde_json::to_vec_pretty(value)
    } else {
        serde_json::to_vec(value)
    }?;
    writer.write_all(&bytes)?;
    writeln!(writer)
}

impl Sink<io::Stdout> {
    pub(crate) fn lock(self) -> Sink<io::StdoutLock<'static>> {
        Sink(self.0.lock())
    }
}

impl<W: Write> Write for Sink<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes).map_err(classify)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush().map_err(classify)
    }
}

fn classify(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::BrokenPipe {
        io::Error::new(io::ErrorKind::BrokenPipe, ClosedStdout)
    } else {
        error
    }
}

pub(crate) fn closed(error: &Error) -> bool {
    match error {
        Error::Io(error) => closed_io(error),
        _ => false,
    }
}

fn closed_io(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(<dyn error::Error + Send + Sync + 'static>::is::<ClosedStdout>)
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_transport_failure_is_not_a_successful_stdout_close() -> Result {
        let (mut stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = stream
            .write_all(b"transport")
            .err()
            .ok_or("expected broken connection")?;
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(!closed_io(&error));
        let error = Sink(stream)
            .write_all(b"stdout")
            .err()
            .ok_or("expected closed stdout")?;
        assert!(closed(&error.into()));
        Ok(())
    }

    #[test]
    fn test_text_records_indent_nested_fields_and_list_items() -> Result {
        let value = serde_json::json!({
            "name": "web",
            "ports": [80, 443],
            "owner": null,
            "labels": {},
            "placement": {"node": "a", "zones": []},
            "replicas": [{"id": 1, "ready": true}],
        });
        let mut out = Vec::new();
        write_value(&mut out, &value, 0)?;
        assert_eq!(
            String::from_utf8(out)?,
            "labels: none\nname: web\nowner: -\nplacement:\n  node: a\n  zones: none\nports: 80, 443\nreplicas:\n  -\n    id: 1\n    ready: true\n"
        );
        Ok(())
    }

    #[test]
    fn test_an_elapsed_time_drops_the_smaller_units() {
        for (ms, text) in [(0, "0ms"), (59_999, "59s"), (3_600_123, "1h")] {
            let to = UnixMillis::from_ms(ms);
            assert_eq!(elapsed(UnixMillis::from_ms(0), to), text);
        }
    }

    #[test]
    fn test_a_span_is_the_duration_a_flag_takes() -> Result {
        for (ms, text) in [(1500, "1500ms"), (90_000, "90s"), (86_400_000, "1d")] {
            assert_eq!(span(ms), text);
            assert_eq!(millis(parse::duration(text)?), ms);
        }
        Ok(())
    }

    #[test]
    fn test_json_output_does_not_erase_the_stdout_close_marker() -> Result {
        let (stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = json(&mut Sink(stream), &vec![1, 2, 3], false)
            .err()
            .ok_or("expected closed stdout")?;
        assert!(closed(&error.into()));
        Ok(())
    }
}
