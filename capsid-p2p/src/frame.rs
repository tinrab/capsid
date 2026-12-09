use std::io;

use capsid_core::frame;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

// The async form of `capsid_core::frame`, for peer streams and the local API.
pub(crate) async fn write_prefixed(
    writer: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
    max: usize,
) -> io::Result<()> {
    writer.write_all(&frame::header(bytes.len(), max)?).await?;
    writer.write_all(bytes).await?;
    writer.flush().await
}

pub(crate) async fn read_prefixed(
    reader: &mut (impl AsyncRead + Unpin),
    max: usize,
) -> io::Result<Vec<u8>> {
    let mut header = [0; frame::HEADER_BYTES];
    reader.read_exact(&mut header).await?;
    let mut bytes = vec![0; frame::length(header, max)?];
    reader.read_exact(&mut bytes).await?;
    Ok(bytes)
}
