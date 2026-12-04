use capsid_protocol::forwarding::MAX_DATA_BYTES;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use crate::{
    error::{Error, Result},
    net::Activity,
};

const RECEIPT: &[u8; 4] = b"DONE";

// Relays a raw byte stream over the guest forwarding protocol: length-prefixed
// data frames, a zero-length frame for end of stream, then a completion
// receipt in each direction once both directions have ended.
pub async fn relay_framed<A, B>(raw: &mut A, framed: &mut B) -> Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let activity = Activity::new();
    let transfer = async {
        let (mut source, mut destination) = tokio::io::split(raw);
        let (mut incoming, mut outgoing) = tokio::io::split(framed);
        let encode = async {
            let mut buffer = [0; MAX_DATA_BYTES];
            loop {
                let count = source.read(&mut buffer).await?;
                outgoing.write_u32(u32::try_from(count)?).await?;
                if count == 0 {
                    outgoing.flush().await?;
                    return Ok::<_, Error>(());
                }

                outgoing.write_all(&buffer[..count]).await?;
                outgoing.flush().await?;
                activity.touch();
            }
        };
        let decode = async {
            let mut buffer = [0; MAX_DATA_BYTES];
            loop {
                let count = usize::try_from(incoming.read_u32().await?)?;
                if count == 0 {
                    destination.shutdown().await?;
                    return Ok::<_, Error>(());
                }

                if count > buffer.len() {
                    return Err(capsid_protocol::Error::DataFrameSize.into());
                }

                incoming.read_exact(&mut buffer[..count]).await?;
                destination.write_all(&buffer[..count]).await?;
                destination.flush().await?;
                activity.touch();
            }
        };
        tokio::try_join!(encode, decode)?;
        outgoing.write_all(RECEIPT).await?;
        outgoing.flush().await?;
        let mut receipt = [0; RECEIPT.len()];
        incoming.read_exact(&mut receipt).await?;
        if receipt != *RECEIPT {
            return Err(capsid_protocol::Error::Receipt.into());
        }
        Ok(())
    };
    activity.bound(transfer).await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use capsid_model::Category;

    use super::*;
    use crate::testing;

    #[tokio::test]
    async fn test_half_close_preserves_return_data_and_completion_receipts() -> testing::Result {
        let (mut application, mut raw) = tokio::io::duplex(65536);
        let (mut framed, mut guest) = tokio::io::duplex(65536);
        let operation = async {
            application.write_all(b"request").await?;
            application.shutdown().await?;
            let mut response = Vec::new();
            application.read_to_end(&mut response).await?;
            assert_eq!(response, b"response after FIN");
            Ok::<_, Error>(())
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
            tokio::try_join!(relay_framed(&mut raw, &mut framed), operation, backend)
        })
        .await??;
        Ok(())
    }

    #[tokio::test]
    async fn test_oversized_guest_frame_is_rejected() -> testing::Result {
        let (_application, mut raw) = tokio::io::duplex(65536);
        let (mut framed, mut guest) = tokio::io::duplex(65536);
        guest.write_u32(u32::MAX).await?;
        let result = relay_framed(&mut raw, &mut framed).await;
        assert_eq!(
            result.err().map(|error| error.category()),
            Some(Category::InvalidInput)
        );
        Ok(())
    }
}
