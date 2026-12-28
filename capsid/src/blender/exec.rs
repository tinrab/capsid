use std::{path::PathBuf, process::ExitCode, str::FromStr, time::Duration};

use capsid_client::Client;
use capsid_core::{is_default, millis, named_enum};
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{Instance, RequestId, Selector};
use capsid_protocol::{Signal, session::BUFFER_BYTES};
use clap::Args;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{fs, time::Instant};

use crate::{
    cli::parse,
    instance::{
        command::{self, Command, Reading},
        files::Files,
        forward,
    },
    output, piped,
};

// A link that the server makes, since each Blender brings its own Python.
const PYTHON: &str = "/var/lib/capsid-blender/python";

const CLIENT: &str = "/opt/capsid-blender/client.py";

// The client's file with the version of the Blender that runs.
pub(crate) const VERSION_FILE: &str = "/var/lib/capsid-blender/version";

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_mins(5);

const MAX_TIMEOUT: Duration = Duration::from_hours(1);

pub(crate) const MAX_VIEWS: usize = 4;

// How long the client may take beside the code: it waits for a Blender that is
// starting, kills one that is stuck, and gets the pictures and a copy of the
// scene afterwards.
const CLIENT_GRACE: Duration = Duration::from_secs(400);

// How long the client may take to end the code after Ctrl-C.
const STOP_TIMEOUT: Duration = Duration::from_secs(30);

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
    pub(crate) enum View {
        Iso = "iso",
        Front = "front",
        Back = "back",
        Left = "left",
        Right = "right",
        Top = "top",
        Bottom = "bottom",
        Camera = "camera",
    }
}

#[derive(Args)]
pub(crate) struct ExecArgs {
    #[arg(help = "The sandbox of `capsid blender start`; it wakes if it sleeps")]
    target: Selector,

    #[arg(
        long,
        help = "Python that gets `bpy`; its variables stay for the next code, and what it assigns to `result` is printed"
    )]
    code: Option<String>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long the code may take, up to 1h; 5m by default"
    )]
    timeout: Option<Duration>,

    #[arg(
        long,
        value_name = "VIEW=FILE.png",
        help = "Write a picture of the scene afterwards, from iso, front, back, left, right, top, bottom, or camera; repeat for up to 4"
    )]
    look: Vec<Look>,
}

#[derive(Clone)]
struct Look {
    view: View,

    file: PathBuf,
}

impl FromStr for Look {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (view, file) = parse::pair(value, "--look", "VIEW=FILE.png")?;
        let view = view
            .parse()
            .map_err(|error| Error::invalid("--look names no view").with_source(error))?;
        Ok(Self {
            view,
            file: file.into(),
        })
    }
}

pub(crate) struct Code {
    pub(crate) text: String,

    pub(crate) timeout: Duration,

    // What to make pictures of afterwards.
    pub(crate) look: Vec<View>,
}

// What the client prints.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Reply {
    // Other code runs, which this request started.
    Running { running: RequestId },

    Answer(Answer),
}

// What the code left behind, or why it failed.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Answer {
    #[serde(default)]
    result: Value,

    #[serde(default, skip_serializing_if = "is_default")]
    output: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    scene: Option<Scene>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) pictures: Vec<Picture>,

    // What went wrong beside the code, such as a view without a camera.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    notes: Vec<String>,

    // Whether Blender started again since the last answer, without its variables.
    #[serde(default, skip_serializing_if = "is_default")]
    restarted: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Scene {
    objects: u64,

    // The first of them.
    names: Vec<String>,

    triangles: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Picture {
    view: View,

    pub(crate) path: String,
}

impl Reply {
    pub(crate) fn of(reading: &Reading) -> Result<Self> {
        Ok(serde_json::from_str(reading.printed("Blender")?)?)
    }
}

// Prints the answer also when the code failed, since its output says how far it
// got.
pub(crate) async fn run(client: &Client, args: ExecArgs) -> Result<ExitCode> {
    let code = Code {
        text: piped::code(args.code)?,
        timeout: args.timeout.unwrap_or(DEFAULT_TIMEOUT),
        look: args.look.iter().map(|look| look.view).collect(),
    };
    let blender = forward::wake(client, &args.target).await?;
    let answer = finish(client, &blender, code).await?;
    let files = Files::of(client, &blender)?;
    for picture in &answer.pictures {
        if let Some(look) = args.look.iter().find(|look| look.view == picture.view) {
            let mut data = Vec::new();
            files.copy_to(&picture.path, 0, None, &mut data).await?;
            fs::write(&look.file, data).await?;
        }
    }

    output::print_json(&answer)?;
    Ok(if answer.error.is_some() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

// Runs the code to its end, or stops it on Ctrl-C.
pub(crate) async fn finish(client: &Client, blender: &Instance, code: Code) -> Result<Answer> {
    let request = RequestId::new();
    let deadline = Instant::now() + code.timeout + CLIENT_GRACE;
    start(client, blender, request, code).await?;
    let read = async |deadline| {
        command::read(client, blender.id, request, 0, BUFFER_BYTES, deadline).await
    };
    let mut shutdown = Shutdown::listen()?;
    let reading = tokio::select! {
        reading = read(deadline) => reading?,
        () = shutdown.requested() => {
            command::signal(client, blender.id, request, Signal::TERM).await?;
            read(Instant::now() + STOP_TIMEOUT).await?
        }
    };
    match Reply::of(&reading)? {
        Reply::Answer(answer) => Ok(answer),
        Reply::Running { .. } => Err(Error::conflict(format!(
            "Blender in {} still runs other code; try again when it is done",
            blender.spec.name
        ))),
    }
}

// Has Blender run code, whose answer the command of the same request writes.
pub(crate) async fn start(
    client: &Client,
    blender: &Instance,
    request: RequestId,
    code: Code,
) -> Result<()> {
    if code.timeout.is_zero() || code.timeout > MAX_TIMEOUT {
        return Err(Error::invalid(format!(
            "the code may take at most {} seconds",
            MAX_TIMEOUT.as_secs()
        )));
    }

    if code.look.len() > MAX_VIEWS {
        return Err(Error::invalid(format!(
            "one call looks from at most {MAX_VIEWS} sides"
        )));
    }

    let views: Vec<_> = code.look.iter().map(|view| view.as_str()).collect();
    let file = format!("/tmp/capsid-{request}.py");
    let command = Command {
        argv: vec![
            PYTHON.to_owned(),
            CLIENT.to_owned(),
            request.to_string(),
            millis(code.timeout).to_string(),
            views.join(","),
            file.clone(),
        ],
        timeout: Some(code.timeout + CLIENT_GRACE),
        ..Command::default()
    };
    command::start_with_file(client, blender, request, command, &file, code.text).await
}
