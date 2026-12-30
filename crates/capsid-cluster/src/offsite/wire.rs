// What the leader and a worker say to each other about the bucket of the
// cluster's backups. The leader opens the channel and asks, one request after
// another, so the bytes of what only workers have never pass through it, and
// the worker gets no more than one key and one signed URL for each piece.

use std::io::ErrorKind;

use capsid_attachment::Failure;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::net::{read_message, write_message};
use capsid_model::bucket::HeldBlob;
use capsid_offsite::{Cut, Pass};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite};

const MAX_MESSAGE_BYTES: u64 = 64 * MIB;

// The leader's first message.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Opening {
    // The certificates that the bucket's own is signed by, if they aren't public.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) roots: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "ask", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Ask {
    // Opens a blob to send.
    Cut {
        blob: HeldBlob,
    },

    // Sends a piece of what was opened last.
    Send {
        piece: usize,
        pass: Pass,
    },

    // Asks how much of a blob is there, which an earlier try may have left.
    Hold {
        blob: HeldBlob,
        bytes: u64,
    },

    // Fetches the piece `digest` of a blob, which starts at `offset`.
    Fetch {
        blob: HeldBlob,

        bytes: u64,

        offset: u64,

        digest: ContentDigest,

        pass: Pass,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Answer {
    // Nothing if the worker doesn't have it.
    Cut {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut: Option<Cut>,
    },

    Sent {
        bytes: u64,
    },

    // How much of the blob is there now.
    Held {
        bytes: u64,
    },

    Failed {
        failure: Failure,
    },
}

pub(crate) async fn write<T: Serialize>(
    channel: &mut (impl AsyncWrite + Unpin),
    message: &T,
) -> Result<()> {
    Ok(write_message(channel, &serde_json::to_vec(message)?).await?)
}

pub(crate) async fn read<T: DeserializeOwned>(channel: &mut (impl AsyncRead + Unpin)) -> Result<T> {
    next(channel)
        .await?
        .ok_or_else(|| Error::busy("the channel about a backup was closed"))
}

// Nothing once the other side closed the channel.
pub(crate) async fn next<T: DeserializeOwned>(
    channel: &mut (impl AsyncRead + Unpin),
) -> Result<Option<T>> {
    match read_message(channel, MAX_MESSAGE_BYTES).await {
        Ok(message) => Ok(Some(serde_json::from_slice(&message)?)),
        Err(capsid_host::Error::Io(error)) if error.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error.into()),
    }
}
