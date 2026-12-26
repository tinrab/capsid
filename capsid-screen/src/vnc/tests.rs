use capsid_core::{
    testing::Result,
    units::{KIB, bytes_usize},
};
use tokio::io::{DuplexStream, duplex};

use super::*;

// A server up to its screen's size, which reads whatever the client sends.
fn serve(width: u16, height: u16, update: Vec<u8>) -> DuplexStream {
    let (client, mut server) = duplex(bytes_usize(64 * KIB));
    tokio::spawn(async move {
        let mut hello = VERSION.to_vec();
        hello.extend([1, NO_AUTHENTICATION, 0, 0, 0, 0]);
        hello.extend(width.to_be_bytes());
        hello.extend(height.to_be_bytes());
        hello.extend(PIXEL_FORMAT);
        hello.extend(4_u32.to_be_bytes());
        hello.extend(b"test");
        hello.extend(update);
        server.write_all(&hello).await?;
        copy(&mut server, &mut sink()).await
    });
    client
}

fn update(x: u16, y: u16, width: u16, height: u16, pixels: &[u8]) -> Vec<u8> {
    let mut update = vec![0, 0, 0, 1];
    for part in [x, y, width, height] {
        update.extend(part.to_be_bytes());
    }

    update.extend(RAW_ENCODING.to_be_bytes());
    update.extend(pixels);
    update
}

#[tokio::test]
async fn test_a_server_paints_only_a_screen_of_a_bounded_size() -> Result {
    let mut parts = update(0, 0, 1, 2, &[1, 2, 3, 0, 4, 5, 6, 0]);
    parts.extend(update(1, 0, 1, 2, &[7, 8, 9, 0, 10, 11, 12, 0]));
    let frame = Screen::open(serve(2, 2, parts)).await?.picture().await?;
    assert_eq!(frame.rgb, [1, 2, 3, 7, 8, 9, 4, 5, 6, 10, 11, 12]);

    assert!(
        Screen::open(serve(u16::MAX, u16::MAX, Vec::new()))
            .await
            .is_err()
    );
    let outside = update(1, 1, 2, 1, &[0; 8]);
    let mut screen = Screen::open(serve(2, 2, outside)).await?;
    assert!(screen.picture().await.is_err());
    let wrapped = update(u16::MAX, 0, 2, 1, &[0; 8]);
    let mut screen = Screen::open(serve(2, 2, wrapped)).await?;
    assert!(screen.picture().await.is_err());
    Ok(())
}

#[test]
fn test_a_scaled_picture_averages_what_it_leaves_out() {
    let frame = Frame {
        width: 3,
        height: 2,
        rgb: [[0, 10, 20], [2, 30, 40], [4, 50, 60]].repeat(2).concat(),
    };
    let scaled = frame.scaled(2, 1);
    assert_eq!((scaled.width, scaled.height), (2, 1));
    assert_eq!(scaled.rgb, [0, 10, 20, 3, 40, 50]);
}
