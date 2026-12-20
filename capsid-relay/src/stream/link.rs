use std::{collections::VecDeque, mem};

use capsid_core::len_u64;
use capsid_protocol::{
    Error, Result,
    stream::{Frame, HEADER_BYTES, MAX_DATA_BYTES, WINDOW_BYTES},
};

capsid_core::checked_conversions!(Error { to_usize -> usize });

// What this side sends: the bytes that the other side hasn't taken yet, kept for
// a connection that is cut.
#[derive(Default)]
struct Outbound {
    kept: VecDeque<u8>,

    // Where `kept` begins in the stream.
    taken: u64,

    // How much of `kept` went over the current connection, the end included;
    // nothing does before the other side has said what it took.
    sent: Option<usize>,

    ended: bool,

    finished: bool,
}

impl Outbound {
    // What there is to take, with the end as one more byte.
    fn length(&self) -> usize {
        self.kept.len() + usize::from(self.ended && !self.finished)
    }

    // Writes the next frame to `output`.
    fn fill(&mut self, output: &mut Vec<u8>) {
        let Some(sent) = self.sent else { return };
        let count = self.kept.len().saturating_sub(sent).min(MAX_DATA_BYTES);
        if count > 0 {
            output.extend(Frame::Data(count).encode());
            output.extend(self.kept.range(sent..sent + count));
            self.sent = Some(sent + count);
        } else if sent < self.length() {
            output.extend(Frame::End.encode());
            self.sent = Some(sent + 1);
        }
    }

    fn acknowledge(&mut self, taken: u64) -> Result<()> {
        let refused = || Error::invalid("the stream took what wasn't sent");
        let count = taken.checked_sub(self.taken).ok_or_else(refused)?;
        let count = to_usize(count, "stream position")?;
        self.sent = Some(match self.sent {
            Some(sent) => sent.checked_sub(count).ok_or_else(refused)?,
            None if count <= self.length() => 0,
            None => return Err(refused()),
        });
        self.taken = taken;
        if count > self.kept.len() {
            self.finished = true;
            self.kept.clear();
        } else {
            self.kept.drain(..count);
        }
        Ok(())
    }
}

// What the other side sends. It counts as taken once the local socket has it.
#[derive(Default)]
struct Inbound {
    waiting: VecDeque<u8>,

    taken: u64,

    ending: bool,

    ended: bool,

    // Nobody reads the local socket any more.
    stopped: bool,
}

impl Inbound {
    fn take(&mut self, count: usize) {
        self.waiting.drain(..count);
        self.taken += len_u64(count);
        if self.ending && self.waiting.is_empty() {
            self.ending = false;
            self.ended = true;
            self.taken += 1;
        }
    }

    fn settle(&mut self) {
        let count = if self.stopped { self.waiting.len() } else { 0 };
        self.take(count);
    }
}

// One end of a stream, with no sockets: what comes from one side of it, and
// what goes to the other.
#[derive(Default)]
pub(crate) struct Link {
    outbound: Outbound,

    inbound: Inbound,

    input: VecDeque<u8>,

    output: Vec<u8>,

    written: usize,

    // What `Taken` said last on this connection.
    told: Option<u64>,

    stop_due: bool,
}

impl Link {
    // Starts on a new connection, where both sides say first what they have.
    pub(crate) fn connect(&mut self) {
        self.outbound.sent = None;
        self.inbound.waiting.clear();
        self.inbound.ending = false;
        self.input.clear();
        self.output.clear();
        self.written = 0;
        self.told = None;
        self.stop_due = self.inbound.stopped && !self.inbound.ended;
    }

    // How much of the local socket's bytes there is room for.
    pub(crate) fn room(&self) -> usize {
        if self.outbound.ended {
            0
        } else {
            WINDOW_BYTES - self.outbound.kept.len()
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        self.outbound.kept.extend(bytes);
    }

    pub(crate) fn end(&mut self) {
        self.outbound.ended = true;
    }

    pub(crate) fn ended(&self) -> bool {
        self.outbound.ended
    }

    // The bytes that the local socket should get next.
    pub(crate) fn arrived(&self) -> &[u8] {
        self.inbound.waiting.as_slices().0
    }

    pub(crate) fn take(&mut self, count: usize) {
        self.inbound.take(count);
    }

    // Whether the local socket got all there is.
    pub(crate) fn arrived_whole(&self) -> bool {
        self.inbound.ended
    }

    // Nobody takes what arrives any more.
    pub(crate) fn stop(&mut self) {
        if !self.inbound.stopped {
            self.inbound.stopped = true;
            self.stop_due = !self.inbound.ended;
            self.inbound.settle();
        }
    }

    pub(crate) fn stopped(&self) -> bool {
        self.inbound.stopped
    }

    pub(crate) fn finished(&self) -> bool {
        self.outbound.finished
            && self.inbound.ended
            && self.told == Some(self.inbound.taken)
            && self.output.is_empty()
    }

    pub(crate) fn ping(&mut self) {
        if self.output.is_empty() && self.told.is_some() {
            self.output.extend(Frame::Ping.encode());
        }
    }

    // What the connection should carry next.
    pub(crate) fn output(&mut self) -> &[u8] {
        if self.output.is_empty() {
            self.fill();
        }
        &self.output[self.written..]
    }

    pub(crate) fn sent(&mut self, count: usize) {
        self.written += count;
        if self.written == self.output.len() {
            self.output.clear();
            self.written = 0;
        }
    }

    fn fill(&mut self) {
        if self.told != Some(self.inbound.taken) {
            self.told = Some(self.inbound.taken);
            self.output
                .extend(Frame::Taken(self.inbound.taken).encode());
        }

        if mem::take(&mut self.stop_due) {
            self.output.extend(Frame::Stop.encode());
        }

        self.outbound.fill(&mut self.output);
    }

    // Takes what the connection carried.
    pub(crate) fn receive(&mut self, bytes: &[u8]) -> Result<()> {
        self.input.extend(bytes);
        while self.input.len() >= HEADER_BYTES {
            let mut header = [0; HEADER_BYTES];
            for (to, from) in header.iter_mut().zip(&self.input) {
                *to = *from;
            }

            let frame = Frame::decode(header)?;
            let count = match frame {
                Frame::Data(count) => count,
                _ => 0,
            };
            if self.input.len() < HEADER_BYTES + count {
                break;
            }

            self.input.drain(..HEADER_BYTES);
            self.handle(frame)?;
        }
        Ok(())
    }

    fn handle(&mut self, frame: Frame) -> Result<()> {
        match frame {
            Frame::Data(count) => {
                let inbound = &mut self.inbound;
                if inbound.ending || inbound.ended || inbound.waiting.len() + count > WINDOW_BYTES {
                    return Err(Error::invalid(
                        "the stream sent more than there is room for",
                    ));
                }

                inbound.waiting.extend(self.input.drain(..count));
                inbound.settle();
            }
            Frame::End => {
                if self.inbound.ending || self.inbound.ended {
                    return Err(Error::invalid("the stream ended twice"));
                }

                self.inbound.ending = true;
                self.inbound.settle();
            }
            Frame::Taken(taken) => self.outbound.acknowledge(taken)?,
            Frame::Stop => self.end(),
            Frame::Ping => {}
            Frame::Gone => {
                return Err(Error::not_found("the stream is gone"));
            }
        }
        Ok(())
    }
}
