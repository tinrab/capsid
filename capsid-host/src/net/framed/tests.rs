use std::{io, time::Duration};

use capsid_core::{Category, testing::Result};

use super::*;
use crate::conversion::to_usize;

#[tokio::test]
async fn test_eof_is_independent_of_physical_pipe_closure_and_preserves_large_reverse_data()
-> Result {
    let (left, right) = tokio::io::duplex(37);
    let (reader, writer) = tokio::io::split(left);
    let mut left = Framed::new(reader, writer);
    let (reader, writer) = tokio::io::split(right);
    let mut right = Framed::new(reader, writer);
    let payload = vec![0x81; 256 * 1024];
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(
            async {
                left.write_all(b"request").await?;
                left.shutdown().await?;
                let mut response = Vec::new();
                left.read_to_end(&mut response).await?;
                assert_eq!(response, payload);
                Ok::<_, io::Error>(())
            },
            async {
                let mut request = Vec::new();
                right.read_to_end(&mut request).await?;
                assert_eq!(request, b"request");
                right.write_all(&payload).await?;
                right.shutdown().await
            }
        )?;
        Ok::<_, io::Error>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn test_physical_disconnect_and_oversized_frames_are_errors() -> Result {
    for bytes in [vec![], vec![0, 0, 0, 5, 1], vec![0xff; 4]] {
        let (mut source, stream) = tokio::io::duplex(32);
        source.write_all(&bytes).await?;
        drop(source);
        let (reader, writer) = tokio::io::split(stream);
        let mut framed = Framed::new(reader, writer);
        assert!(framed.read_to_end(&mut Vec::new()).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn test_half_close_preserves_return_data_and_completion_receipts() -> Result {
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
            let size = to_usize(guest.read_u32().await?, "frame length")?;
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
async fn test_oversized_guest_frame_is_rejected() -> Result {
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
