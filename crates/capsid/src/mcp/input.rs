use capsid_core::named_enum;
use schemars::JsonSchema;
use serde::Deserialize;

use crate::blender::exec::View;

// The descriptions are what a model reads to fill each field, so they say
// what a value does rather than restate its name.

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Wait {
    #[schemars(description = HANDLE)]
    pub(crate) handle: String,

    #[schemars(description = "Milliseconds to wait for the result; 45000 by default and at most")]
    pub(crate) wait_ms: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cancel {
    #[schemars(description = HANDLE)]
    pub(crate) handle: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Run {
    #[schemars(
        description = "An OCI image reference, such as docker.io/library/python:3.13-slim, or an image of the project, as image_list returns it; without one, the image that the person who set up this server chose, if they did"
    )]
    pub(crate) image: Option<String>,

    #[schemars(description = "A name for the sandbox; Capsid picks one when it's left out")]
    pub(crate) name: Option<String>,

    #[serde(default)]
    #[schemars(
        description = "The program and its arguments. Leave it out for a sandbox to work in, which then stays up for sandbox_exec. Long work belongs there too, since the sandbox sleeps while only this program works"
    )]
    pub(crate) command: Vec<String>,

    #[schemars(description = "Replaces the image's entrypoint")]
    pub(crate) entrypoint: Option<String>,

    #[serde(default)]
    #[schemars(
        description = "Run what the image starts by itself, such as a server, or anything in an image without /bin/sh"
    )]
    pub(crate) image_command: bool,

    #[serde(default)]
    #[schemars(description = "Environment variables as NAME=VALUE")]
    pub(crate) env: Vec<String>,

    #[schemars(description = "The working directory")]
    pub(crate) workdir: Option<String>,

    #[schemars(description = "The user, as NAME, UID, or UID:GID")]
    pub(crate) user: Option<String>,

    #[schemars(description = "Virtual CPUs; 1 by default")]
    pub(crate) cpus: Option<u8>,

    #[schemars(description = "Memory in MiB; 512 by default")]
    pub(crate) memory_mib: Option<u32>,

    #[schemars(
        description = "The part of the memory, in MiB, that the sandbox has for sure; all of it by default. With less, it may sleep when its host runs out"
    )]
    pub(crate) memory_reserve_mib: Option<u32>,

    #[schemars(description = "Writable disk in MiB; 2048 by default")]
    pub(crate) writable_mib: Option<u32>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Sandbox {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,
}

// A sandbox to stop or remove.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Change {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Exec {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(
        description = "The program and its arguments, run without a shell; use [\"sh\", \"-c\", \"...\"] for pipes and redirects"
    )]
    pub(crate) command: Vec<String>,

    #[schemars(description = "The working directory")]
    pub(crate) workdir: Option<String>,

    #[schemars(description = "The user, as NAME, UID, or UID:GID")]
    pub(crate) user: Option<String>,

    #[serde(default)]
    #[schemars(description = "Environment variables as NAME=VALUE")]
    pub(crate) env: Vec<String>,

    #[schemars(
        description = "Milliseconds before the command gets SIGTERM, and SIGKILL 10 seconds later; the result then says timed_out. No limit by default"
    )]
    pub(crate) timeout_ms: Option<u64>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Path {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Read {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[schemars(description = "The first byte to read; 0 by default")]
    pub(crate) offset: Option<u64>,

    #[schemars(description = "The most bytes to read; at most 1048576, which is the default")]
    pub(crate) length: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Transfer {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[schemars(
        description = "The file on the machine of your shell, as an absolute path or one from the shell's working directory; by default the name that the file has in the sandbox"
    )]
    pub(crate) local: Option<String>,
}

named_enum! {
    #[derive(Clone, Copy, Default, Deserialize, JsonSchema)]
    pub(crate) enum Encoding {
        #[default]
        Text = "text",
        Base64 = "base64",
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Write {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[schemars(description = "The file's new content")]
    pub(crate) content: String,

    #[serde(default)]
    #[schemars(description = "How `content` is written: text as it is, or base64 for bytes")]
    pub(crate) encoding: Encoding,

    #[serde(default)]
    #[schemars(description = "Add to the end of the file instead of replacing it")]
    pub(crate) append: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stat {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[serde(default)]
    #[schemars(description = "Describe what a final symlink points to instead of the link itself")]
    pub(crate) follow: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Chmod {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[schemars(description = "Octal permission bits as text, such as \"640\" or \"755\"")]
    pub(crate) mode: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Mkdir {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[serde(default)]
    #[schemars(description = "Make missing parents, and accept a directory that is there")]
    pub(crate) parents: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Remove {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = PATH)]
    pub(crate) path: String,

    #[serde(default)]
    #[schemars(description = "Remove a directory and everything in it")]
    pub(crate) recursive: bool,

    #[serde(default)]
    #[schemars(description = "Succeed when the path is gone already")]
    pub(crate) missing_ok: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rename {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = "The absolute path to rename")]
    pub(crate) from: String,

    #[schemars(description = "Its new absolute path; a file there is replaced")]
    pub(crate) to: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fork {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = "How many forks to start; 1 by default")]
    pub(crate) count: Option<u16>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capture {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = "A name for the checkpoint")]
    pub(crate) name: Option<String>,

    #[schemars(
        description = "The sandbox keeps running after the capture; false stops it. True by default"
    )]
    pub(crate) keep_running: Option<bool>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkpoint {
    #[schemars(description = CHECKPOINT)]
    pub(crate) checkpoint: String,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CheckpointFork {
    #[schemars(description = CHECKPOINT)]
    pub(crate) checkpoint: String,

    #[schemars(description = "How many forks to start; 1 by default")]
    pub(crate) count: Option<u16>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Commit {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = IMAGE_NAME)]
    pub(crate) name: String,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Build {
    #[schemars(description = "The text of the Dockerfile")]
    pub(crate) dockerfile: String,

    #[schemars(description = IMAGE_NAME)]
    pub(crate) name: String,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Browser {
    #[schemars(description = "A name for the browser's sandbox")]
    pub(crate) name: String,

    #[schemars(description = "The page to open")]
    pub(crate) url: Option<String>,

    #[schemars(
        description = "The volume that keeps cookies, sign-ins, and history for later browsers, and which one browser at a time can use; made if it's missing. Without it they go with the browser"
    )]
    pub(crate) profile: Option<String>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Code {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(
        description = "JavaScript that gets Playwright's `page` (the tab in front), `context`, and `browser`, `state`, an object that is kept between calls, and `console`; it may `await`, and what it `return`s is the result's value"
    )]
    pub(crate) code: String,

    #[schemars(
        description = "Milliseconds that the code may take; 60000 by default, at most 600000, so set it for a long script. After that the result has an `error`, `state` stays, and the code may still run; only code that never awaits is killed, which empties `state`"
    )]
    pub(crate) timeout_ms: Option<u64>,

    #[serde(default)]
    #[schemars(description = "Also return a picture of the screen after the code ran")]
    pub(crate) screenshot: bool,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fill {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = "A Playwright selector of the field, such as input[type=password]")]
    pub(crate) selector: String,

    #[schemars(description = "The secret's name, one of those that browser_start returned")]
    pub(crate) secret: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Question {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(description = "What the person should do, as plain text of up to 500 characters")]
    pub(crate) message: String,

    #[schemars(
        description = "Milliseconds that the question stays on the screen; 300000 by default, at most 600000"
    )]
    pub(crate) timeout_ms: Option<u64>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Blender {
    #[schemars(description = "A name for Blender's sandbox")]
    pub(crate) name: String,

    #[schemars(description = "Virtual CPUs; 2 by default")]
    pub(crate) cpus: Option<u8>,

    #[schemars(description = "Memory in MiB; 2048 by default")]
    pub(crate) memory_mib: Option<u32>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Script {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(
        description = "Python that has `bpy`; a scene starts as Blender's usual one, with a cube, a light, and a camera"
    )]
    pub(crate) code: String,

    #[schemars(
        description = "Milliseconds that the code may take; 300000 by default, at most 3600000. Python code is then interrupted, and the scene stays as it is"
    )]
    pub(crate) timeout_ms: Option<u64>,

    #[serde(default)]
    #[schemars(
        description = "Up to 4 views to return pictures of, such as [\"iso\", \"front\"]. All but `camera`, which looks through the scene's camera, frame every visible object. They show shapes and base colors, without lights or textures"
    )]
    pub(crate) look: Vec<View>,

    #[schemars(description = WAIT_MS)]
    pub(crate) wait_ms: Option<u64>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

named_enum! {
    #[derive(Clone, Copy, Default, Deserialize, JsonSchema)]
    pub(crate) enum Button {
        #[default]
        Left = "left",
        Middle = "middle",
        Right = "right",
    }
}

impl From<Button> for capsid_screen::Button {
    fn from(button: Button) -> Self {
        match button {
            Button::Left => Self::Left,
            Button::Middle => Self::Middle,
            Button::Right => Self::Right,
        }
    }
}

named_enum! {
    #[derive(Clone, Copy, Deserialize, JsonSchema)]
    pub(crate) enum Direction {
        Up = "up",
        Down = "down",
        Left = "left",
        Right = "right",
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    #[schemars(description = "Click at a pixel of the last picture")]
    Click {
        x: u16,

        y: u16,

        #[serde(default)]
        button: Button,

        #[schemars(description = "2 for a double click, 3 for a triple click")]
        count: Option<u8>,
    },

    #[schemars(description = "Move the pointer without a click")]
    Move { x: u16, y: u16 },

    #[schemars(description = "Type text where the focus is")]
    Type { text: String },

    #[schemars(description = "Press keys together")]
    Press {
        #[schemars(description = "Such as Enter, ctrl+a, or alt+F4")]
        keys: String,
    },

    #[schemars(description = "Turn the wheel over a pixel of the last picture")]
    Scroll {
        x: u16,

        y: u16,

        direction: Direction,

        #[schemars(description = "Steps of the wheel, from 1 to 50; 3 by default")]
        steps: Option<u8>,
    },
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Act {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,

    #[schemars(
        description = "What to do, in this order; at most 32. A place is in pixels of the last picture of the screen, from its top left corner"
    )]
    pub(crate) actions: Vec<Action>,
}

const SANDBOX: &str = "The sandbox's name or ID";

const IMAGE_NAME: &str = "The image's name, which starts with agent- unless the person who set up this server chose another prefix; an image that has it already gets a new version";

const CHECKPOINT: &str = "The checkpoint's name or ID";

const PATH: &str = "An absolute path inside the sandbox, without `..`";

const HANDLE: &str = "The `handle` of the last answer about it";

const WAIT_MS: &str = "Milliseconds to wait for the result before a handle is returned; 30000 by default, at most 45000, and 0 returns at once";

const REQUEST_ID: &str = "A UUID that you make up, for a retry when the answer got lost: a call with the same one returns the first call's result instead of acting again";
