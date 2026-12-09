use std::{
    error::Error as StdError,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use capsid_error::Error;
use capsid_model::RequestId;
use serde::Serialize;
use serde_json::{Map, Value};

#[derive(Debug)]
struct ClosedStdout;

impl fmt::Display for ClosedStdout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("stdout closed")
    }
}

impl StdError for ClosedStdout {}

pub(crate) struct Output<W>(W);

pub(crate) fn stdout() -> Output<io::Stdout> {
    Output(io::stdout())
}

pub(crate) fn print_json(value: &impl Serialize) -> io::Result<()> {
    json(&mut stdout().lock(), value, true)
}

pub(crate) fn show(
    json: bool,
    value: &impl Serialize,
    text: impl FnOnce(&mut Output<io::StdoutLock<'static>>) -> io::Result<()>,
) -> io::Result<()> {
    if json {
        print_json(value)
    } else {
        text(&mut stdout().lock())
    }
}

// Prints a record as JSON with `--json`, and otherwise as indented
// `field: value` lines for a reader.
pub(crate) fn describe(json: bool, value: &impl Serialize) -> io::Result<()> {
    if json {
        return print_json(value);
    }

    let value = serde_json::to_value(value)?;
    write_value(&mut stdout().lock(), &value, 0)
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

// Progress on stderr, which --json suppresses; `details` names what the
// request acts on and may be empty.
pub(crate) fn announce(what: &str, id: RequestId, details: &str, json: bool) {
    match (json, details.is_empty()) {
        (true, _) => {}
        (false, true) => eprintln!("{what} request {id}"),
        (false, false) => eprintln!("{what} request {id} {details}"),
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
                .unwrap_or(Path::new(".")),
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

impl Output<io::Stdout> {
    pub(crate) fn lock(self) -> Output<io::StdoutLock<'static>> {
        Output(self.0.lock())
    }
}

impl<W: Write> Write for Output<W> {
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
        .is_some_and(|inner| inner.is::<ClosedStdout>())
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
        let error = Output(stream)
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
    fn test_json_output_does_not_erase_the_stdout_close_marker() -> Result {
        let (stream, peer) = UnixStream::pair()?;
        drop(peer);
        let error = json(&mut Output(stream), &vec![1, 2, 3], false)
            .err()
            .ok_or("expected closed stdout")?;
        assert!(closed(&error.into()));
        Ok(())
    }
}
