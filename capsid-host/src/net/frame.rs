use std::io;

use capsid_protocol::{
    FRAME_HEADER_BYTES, MAX_FRAME_BYTES, decode_frame, encode_frame, frame_length,
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

pub async fn read_frame<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    let mut header = [0; FRAME_HEADER_BYTES];
    stream.read_exact(&mut header).await?;
    let mut body = vec![0; frame_length(header, MAX_FRAME_BYTES)?];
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
