use super::*;

const HELLO: &[u8] = b"RFB 003.008\n\x01\x00";

const LOOK: [u8; 10] = [3, 1, 0, 0, 0, 0, 4, 0, 3, 0];

const PIXELS: [u8; 20] = [
    0, 0, 0, 0, 32, 24, 0, 1, 0, 255, 0, 255, 0, 255, 0, 8, 16, 0, 0, 0,
];

// However the network cuts it.
fn piecewise(sent: &[u8], mut pass: impl FnMut(&[u8]) -> Option<Vec<u8>>) -> Option<Vec<u8>> {
    let pieces: Option<Vec<_>> = sent.iter().map(|byte| pass(&[*byte])).collect();
    pieces.map(|pieces| pieces.concat())
}

#[test]
fn test_a_viewer_gets_pictures_and_cannot_use_the_screen() {
    let offer = [6, 0, 0, 0, 0, 0, 0, 2, b'h', b'i'];
    // Tight, whose length doesn't show, and raw.
    let encodings = [2, 0, 0, 2, 0, 0, 0, 7, 0, 0, 0, 0];
    let sent = [HELLO, &PIXELS, &encodings, &offer, &LOOK].concat();
    let seen = [
        b"RFB 003.008\n\x01\x01".as_slice(),
        &PIXELS,
        &[2, 0, 0, 1, 0, 0, 0, 0],
        &LOOK,
    ]
    .concat();
    assert_eq!(Asked::default().pass(&sent), Some(seen.clone()));
    let mut asked = Asked::default();
    assert_eq!(piecewise(&sent, |piece| asked.pass(piece)), Some(seen));

    for steers in [
        // A key, the pointer, the screen's size, and a key of QEMU's.
        &[4, 1, 0, 0, 0, 0, 0, 97][..],
        &[5, 1, 0, 9, 0, 9],
        &[251, 0, 4, 0, 3, 0, 0, 0],
        &[255, 0, 0, 1, 0, 0, 0, 97, 0, 0, 0, 30],
    ] {
        let sent = [HELLO, &PIXELS, &LOOK, steers].concat();
        assert_eq!(Asked::default().pass(&sent), None);
    }
    // Without a format, the length of a picture isn't known.
    assert_eq!(Asked::default().pass(&[HELLO, &LOOK].concat()), None);
    assert_eq!(Asked::default().pass(b"RFB 003.003\n"), None);
}

#[test]
fn test_a_viewer_does_not_get_what_someone_copied() {
    let greeting = [
        b"RFB 003.008\n\x01\x01\0\0\0\0\0\x02\0\x01".as_slice(),
        &PIXELS[4..],
        b"\0\0\0\x01x",
    ]
    .concat();
    let copied = b"\x03\0\0\0\0\0\0\x02hi";
    let rectangle = |width: u8, encoding: i32, content: &[u8]| {
        let encoding = encoding.to_be_bytes();
        [&[0, 0, 0, 0, 0, width, 0, 1], &encoding[..], content].concat()
    };
    let update = [
        [0, 0, 0, 9].to_vec(),
        rectangle(2, RAW, &[3; 8]),
        rectangle(2, COPY_RECTANGLE, &[3; 4]),
        rectangle(2, ZRLE, &[0, 0, 0, 2, 3, 3]),
        rectangle(2, CURSOR, &[3; 9]),
        rectangle(
            2,
            EXTENDED_DESKTOP_SIZE,
            &[&[1, 0, 0, 0][..], &[3; 16]].concat(),
        ),
        // The update ends here, whatever its start says.
        rectangle(0, LAST_RECTANGLE, &[]),
    ]
    .concat();
    let fence = [FENCE, 0, 0, 0, 128, 0, 0, 0, 1, 3];
    let sent = [&greeting, &copied[..], &update, copied, &fence, copied].concat();
    let seen = [&greeting[..], &update, &fence].concat();
    assert_eq!(Shown::default().pass(&sent), Some(seen.clone()));
    let mut shown = Shown::default();
    assert_eq!(piecewise(&sent, |piece| shown.pass(piece)), Some(seen));

    let tight = [&greeting[..], &[0, 0, 0, 1], &rectangle(2, 7, &[])].concat();
    assert_eq!(Shown::default().pass(&tight), None);
}
