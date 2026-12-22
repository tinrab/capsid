use std::io;

use capsid_core::{frame, len_u64};
use capsid_protocol::{MAX_FRAME_BYTES, decode_frame, encode_frame};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use crate::{
    conversion::to_usize,
    error::{Error, Result},
};

pub async fn read_frame<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    let mut header = [0; frame::HEADER_BYTES];
    stream.read_exact(&mut header).await?;
    let mut body = vec![0; frame::length(header, MAX_FRAME_BYTES)?];
    stream.read_exact(&mut body).await?;
    decode_frame(&body)
}

pub async fn write_frame<T: Serialize>(
    stream: &mut (impl AsyncWrite + Unpin),
    value: &T,
) -> io::Result<()> {
    stream.write_all(&encode_frame(value)?).await?;
    // Peer tunnels may buffer their final packet. Make the complete frame
    // visible before a caller starts waiting for the corresponding response.
    stream.flush().await
}

// A message of any bytes after its length, a `u64`, for what outgrows a frame.
pub async fn read_message(stream: &mut (impl AsyncRead + Unpin), max: u64) -> Result<Vec<u8>> {
    let length = stream.read_u64().await?;
    if length > max {
        return Err(Error::invalid(format!(
            "a message holds at most {max} bytes, not {length}"
        )));
    }

    let mut message = vec![0; to_usize(length, "message length")?];
    stream.read_exact(&mut message).await?;
    Ok(message)
}

pub async fn write_message(
    stream: &mut (impl AsyncWrite + Unpin),
    message: &[u8],
) -> io::Result<()> {
    stream.write_u64(len_u64(message.len())).await?;
    stream.write_all(message).await?;
    stream.flush().await
}
