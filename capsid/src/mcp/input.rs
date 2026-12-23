use capsid_core::named_enum;
use schemars::JsonSchema;
use serde::Deserialize;

// The descriptions are what a model reads to fill each field, so they say
// what a value does rather than restate its name.

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Run {
    #[schemars(description = "An OCI image reference, such as docker.io/library/python:3.13-slim")]
    pub(crate) image: String,

    #[schemars(description = "A name for the sandbox; Capsid picks one when it's left out")]
    pub(crate) name: Option<String>,

    #[serde(default)]
    #[schemars(
        description = "The program and its arguments; the image's command when empty. A sandbox to work in should run something that stays up, such as [\"sleep\", \"infinity\"]"
    )]
    pub(crate) command: Vec<String>,

    #[schemars(description = "Replaces the image's entrypoint")]
    pub(crate) entrypoint: Option<String>,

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

    #[schemars(description = "Writable disk in MiB; 2048 by default")]
    pub(crate) writable_mib: Option<u32>,

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Sandbox {
    #[schemars(description = SANDBOX)]
    pub(crate) sandbox: String,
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
        description = "Milliseconds before the command gets SIGTERM; 60000 by default, at most 600000"
    )]
    pub(crate) timeout_ms: Option<u64>,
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

    #[serde(default)]
    #[schemars(description = "The first byte to read")]
    pub(crate) offset: u64,

    #[schemars(description = "The most bytes to read; at most 1048576, which is the default")]
    pub(crate) length: Option<u64>,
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

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkpoint {
    #[schemars(description = CHECKPOINT)]
    pub(crate) checkpoint: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Restore {
    #[schemars(description = CHECKPOINT)]
    pub(crate) checkpoint: String,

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

    #[schemars(description = REQUEST_ID)]
    pub(crate) request_id: Option<String>,
}

const SANDBOX: &str = "The sandbox's name or ID";

const CHECKPOINT: &str = "The checkpoint's name or ID";

const PATH: &str = "An absolute path inside the sandbox, without `..`";

const REQUEST_ID: &str = "A UUID that makes a retry safe: the same ID returns the first call's result instead of acting again. The result includes the ID that was used";
