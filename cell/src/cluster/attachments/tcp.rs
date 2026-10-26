//! Translate authorized raw TCP attachment bytes to the existing guest framing.

use std::io;
use std::time::Duration;

use cell_protocol::forwarding::DATA_LIMIT;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::watch;
use tokio::time::Instant;

const IDLE: Duration = Duration::from_secs(300);
const LIFETIME: Duration = Duration::from_secs(24 * 3600);

async fn idle(mut activity: watch::Receiver<Instant>) {
    loop {
        let deadline = *activity.borrow_and_update() + IDLE;
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return,
            result = activity.changed() => if result.is_err() { return; },
        }
    }
}

pub(super) async fn relay<A, B>(raw: &mut A, framed: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (activity, changes) = watch::channel(Instant::now());
    let transfer = async {
        let (mut source, mut destination) = tokio::io::split(raw);
        let (mut incoming, mut outgoing) = tokio::io::split(framed);
        let encode = async {
            let mut buffer = [0; DATA_LIMIT];
            loop {
                let count = source.read(&mut buffer).await?;
                outgoing
                    .write_u32(u32::try_from(count).map_err(io::Error::other)?)
                    .await?;
                if count == 0 {
                    outgoing.flush().await?;
                    return Ok::<_, io::Error>(());
                }
                outgoing.write_all(&buffer[..count]).await?;
                outgoing.flush().await?;
                activity.send_replace(Instant::now());
            }
        };
        let decode = async {
            let mut buffer = [0; DATA_LIMIT];
            loop {
                let count =
                    usize::try_from(incoming.read_u32().await?).map_err(io::Error::other)?;
                if count == 0 {
                    destination.shutdown().await?;
                    return Ok::<_, io::Error>(());
                }
                if count > buffer.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "oversized TCP data frame",
                    ));
                }
                incoming.read_exact(&mut buffer[..count]).await?;
                destination.write_all(&buffer[..count]).await?;
                destination.flush().await?;
                activity.send_replace(Instant::now());
            }
        };
        tokio::try_join!(encode, decode)?;
        outgoing.write_all(b"DONE").await?;
        outgoing.flush().await?;
        let mut receipt = [0; 4];
        incoming.read_exact(&mut receipt).await?;
        if &receipt != b"DONE" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid TCP completion receipt",
            ));
        }
        Ok(())
    };
    tokio::select! {
        result = tokio::time::timeout(LIFETIME, transfer) => result.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?,
        _ = idle(changes) => Err(io::ErrorKind::TimedOut.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_half_close_preserves_return_data_and_completion_receipts() -> io::Result<()> {
        let (mut application, mut raw) = tokio::io::duplex(65536);
        let (mut framed, mut guest) = tokio::io::duplex(65536);
        let operation = async {
            application.write_all(b"request").await?;
            application.shutdown().await?;
            let mut response = Vec::new();
            application.read_to_end(&mut response).await?;
            assert_eq!(response, b"response after FIN");
            Ok::<_, io::Error>(())
        };
        let backend = async {
            let mut request = Vec::new();
            loop {
                let size = guest.read_u32().await? as usize;
                if size == 0 {
                    break;
                }
                let offset = request.len();
                request.resize(offset + size, 0);
                guest.read_exact(&mut request[offset..]).await?;
            }
            assert_eq!(request, b"request");
            guest.write_u32(18).await?;
            guest.write_all(b"response after FIN").await?;
            guest.write_u32(0).await?;
            let mut receipt = [0; 4];
            guest.read_exact(&mut receipt).await?;
            assert_eq!(&receipt, b"DONE");
            guest.write_all(b"DONE").await?;
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::try_join!(relay(&mut raw, &mut framed), operation, backend)
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }

    #[tokio::test]
    async fn test_oversized_guest_frame_is_rejected() -> io::Result<()> {
        let (_application, mut raw) = tokio::io::duplex(65536);
        let (mut framed, mut guest) = tokio::io::duplex(65536);
        guest.write_u32(u32::MAX).await?;
        let result = relay(&mut raw, &mut framed).await;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        Ok(())
    }
}
