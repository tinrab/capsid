// An operator's ledger call on an attachment channel. The caller writes the
// call as one `entries` message after its length, a u64; the worker answers
// with one message of the same shape that carries the answer or the failure.

use capsid_error::Result;
use capsid_host::net::{read_message, write_message};
use capsid_model::ledger::{Answer, Call, MAX_MESSAGE_BYTES};
use capsid_protocol::{entries, reason};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};

use crate::Failure;

#[derive(Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum Outcome {
    Answered { answer: Answer },

    Failed { failure: Failure },
}

pub async fn call<T: AsyncRead + AsyncWrite + Unpin>(
    channel: &mut T,
    call: &Call,
    bodies: &[Vec<u8>],
) -> Result<(Answer, Vec<Vec<u8>>)> {
    write_message(channel, &entries::encode_message(call, bodies)?).await?;
    let answer = read_message(channel, MAX_MESSAGE_BYTES).await?;
    let (outcome, bodies): (Outcome, _) = entries::decode_message(&answer)?;
    match outcome {
        Outcome::Answered { answer } => Ok((answer, bodies)),
        Outcome::Failed { failure } => Err(failure.error()),
    }
}

pub async fn read_call<T: AsyncRead + Unpin>(channel: &mut T) -> Result<(Call, Vec<Vec<u8>>)> {
    let call = read_message(channel, MAX_MESSAGE_BYTES).await?;
    Ok(entries::decode_message(&call)?)
}

pub async fn answer<T: AsyncWrite + Unpin>(
    channel: &mut T,
    answered: Result<(Answer, Vec<Vec<u8>>)>,
) -> Result<()> {
    let message = match answered {
        Ok((answer, bodies)) => entries::encode_message(&Outcome::Answered { answer }, &bodies)?,
        Err(error) => entries::encode_message(
            &Outcome::Failed {
                failure: Failure {
                    category: error.category(),
                    message: reason::of(&error),
                },
            },
            &[] as &[Vec<u8>],
        )?,
    };
    write_message(channel, &message).await?;
    channel.shutdown().await?;
    Ok(())
}
