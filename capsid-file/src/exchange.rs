use std::{
    io,
    thread::{self, Builder},
};

use capsid_core::{
    thread::JoinExt as _,
    units::{KIB, bytes_usize},
};

const SENDER_STACK_BYTES: usize = bytes_usize(256 * KIB);

// What each side of `send_with_reply` ended with.
pub struct Exchange<W, E, T> {
    pub sent: Result<(), E>,

    pub reply: T,

    pub writer: W,
}

// Runs `send` on `writer` in a second thread while `receive` reads the
// receiver's reply on this one, so a receiver that refuses early is heard
// instead of leaving the sender blocked on a full stream. A failed send calls
// `unblock` on the writer, such as shutting the stream down, so that the reply
// read ends too.
pub fn send_with_reply<W, E, T>(
    writer: W,
    send: impl FnOnce(&mut W) -> Result<(), E> + Send,
    unblock: impl FnOnce(&mut W) + Send,
    receive: impl FnOnce() -> T,
) -> io::Result<Exchange<W, E, T>>
where
    W: Send,
    E: Send,
{
    thread::scope(|scope| {
        let sending = Builder::new()
            .name("copy-sender".into())
            .stack_size(SENDER_STACK_BYTES)
            .spawn_scoped(scope, move || {
                let mut writer = writer;
                let sent = send(&mut writer);
                if sent.is_err() {
                    unblock(&mut writer);
                }
                (sent, writer)
            })?;
        let reply = receive();
        let (sent, writer) = sending.join_named("copy sender")?;
        Ok(Exchange {
            sent,
            reply,
            writer,
        })
    })
}
