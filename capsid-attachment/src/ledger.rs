// An operator's ledger call on an attachment channel. The caller writes the
// call as one `entries` message after its length, a u64; the worker answers
// with one message of the same shape that carries the answer or the failure.

use capsid_core::{len_u64, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::ledger::{Answer, Call};
use capsid_protocol::{entries, reason};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::Failure;

// A page of entries or a part of a snapshot, and its framing.
const MAX_MESSAGE: u64 = 8 * MIB;

#[derive(Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum Outcome {
    Answered { answer: Answer },

    Failed { failure: Failure },
}

async fn write<T: AsyncWrite + Unpin>(channel: &mut T, message: &[u8]) -> Result<()> {
    channel.write_u64(len_u64(message.len())).await?;
    channel.write_all(message).await?;
    channel.flush().await?;
    Ok(())
}

async fn read<T: AsyncRead + Unpin>(channel: &mut T) -> Result<Vec<u8>> {
    let length = channel.read_u64().await?;
    if length > MAX_MESSAGE {
        return Err(Error::invalid(format!(
            "ledger message of {length} bytes exceeds {MAX_MESSAGE}"
        )));
    }

    let mut message = vec![0; usize::try_from(length)?];
    channel.read_exact(&mut message).await?;
    Ok(message)
}

pub async fn call<T: AsyncRead + AsyncWrite + Unpin>(
    channel: &mut T,
    call: &Call,
    bodies: &[Vec<u8>],
) -> Result<(Answer, Vec<Vec<u8>>)> {
    write(channel, &entries::encode_message(call, bodies)?).await?;
    let (outcome, bodies): (Outcome, _) = entries::decode_message(&read(channel).await?)?;
    match outcome {
        Outcome::Answered { answer } => Ok((answer, bodies)),
        Outcome::Failed { failure } => Err(failure.error()),
    }
}

pub async fn read_call<T: AsyncRead + Unpin>(channel: &mut T) -> Result<(Call, Vec<Vec<u8>>)> {
    Ok(entries::decode_message(&read(channel).await?)?)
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
            &Vec::<Vec<u8>>::new(),
        )?,
    };
    write(channel, &message).await?;
    channel.shutdown().await?;
    Ok(())
}
