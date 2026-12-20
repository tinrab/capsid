use std::{
    io::Read as _,
    net::Shutdown,
    os::fd::OwnedFd,
    sync::mpsc::{self, Receiver, Sender},
    thread,
};

use capsid_core::{testing::Result, thread::JoinExt as _};
use capsid_protocol::stream::WINDOW_BYTES;

use super::{link::Link, *};

// A small linear generator, so that each seed always plays the same.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        usize::try_from(self.0 >> 33).unwrap_or_default() % limit
    }
}

// A program at one end: what it still writes, and what it read.
struct End {
    link: Link,

    writes: Vec<u8>,

    ends: bool,

    read: Vec<u8>,

    // Leaves after it read this much.
    leaves_after: Option<usize>,
}

impl End {
    fn new(writes: Vec<u8>, leaves_after: Option<usize>) -> Self {
        let mut link = Link::default();
        link.connect();
        Self {
            link,
            writes,
            ends: false,
            read: Vec::new(),
            leaves_after,
        }
    }

    fn act(&mut self, random: &mut Random) {
        if self
            .leaves_after
            .is_some_and(|after| self.read.len() >= after)
        {
            self.link.stop();
            self.writes.clear();
        }

        let count = random
            .below(40_000)
            .min(self.link.room())
            .min(self.writes.len());
        let rest = self.writes.split_off(count);
        self.link.push(&self.writes);
        self.writes = rest;
        if self.writes.is_empty() && !self.ends {
            self.ends = true;
            self.link.end();
        }

        let arrived = self.link.arrived();
        let count = random.below(40_000).min(arrived.len());
        self.read.extend(&arrived[..count]);
        self.link.take(count);
    }
}

// Carries at most `limit` bytes, and returns how many it did.
fn carry(from: &mut Link, to: &mut Link, limit: usize) -> Result<usize> {
    let bytes = from.output();
    let bytes = bytes[..limit.min(bytes.len())].to_vec();
    from.sent(bytes.len());
    to.receive(&bytes)?;
    Ok(bytes.len())
}

fn numbered(count: usize) -> Vec<u8> {
    (0..251).cycle().take(count).collect()
}

// Plays a stream whose connections are cut after the numbers of bytes that
// `cuts` gives.
fn play(left: &mut End, right: &mut End, random: &mut Random, cuts: &[usize]) -> Result {
    let mut cuts = cuts.iter().copied();
    let mut until = cuts.next();
    for _ in 0..1_000_000 {
        if left.link.finished() && right.link.finished() {
            return Ok(());
        }

        left.act(random);
        right.act(random);
        for leftward in [false, true] {
            let limit = until.unwrap_or(usize::MAX).min(1 + random.below(30_000));
            let count = if leftward {
                carry(&mut right.link, &mut left.link, limit)?
            } else {
                carry(&mut left.link, &mut right.link, limit)?
            };
            if let Some(left) = &mut until {
                *left -= count;
            }
        }

        if until == Some(0) {
            until = cuts.next();
            left.link.connect();
            right.link.connect();
        }
    }
    Err("the stream never ended".into())
}

#[test]
fn test_both_ends_see_the_same_bytes_wherever_the_connection_is_cut() -> Result {
    let (there, back) = (numbered(300), numbered(200));
    for cut in 0..700 {
        let mut random = Random(cut as u64 + 1);
        let mut left = End::new(there.clone(), None);
        let mut right = End::new(back.clone(), None);
        play(&mut left, &mut right, &mut random, &[cut, cut / 2, 1])
            .map_err(|error| format!("cut at {cut}: {error}"))?;
        assert_eq!(right.read, there, "cut at {cut}");
        assert_eq!(left.read, back, "cut at {cut}");
    }
    Ok(())
}

#[test]
fn test_long_streams_survive_many_cuts() -> Result {
    for seed in 1..60 {
        let mut random = Random(seed);
        let (there, back) = (
            numbered(random.below(3 * WINDOW_BYTES)),
            numbered(random.below(3 * WINDOW_BYTES)),
        );
        let cuts: Vec<_> = (0..20).map(|_| random.below(100_000)).collect();
        let leaves_after = (seed % 3 == 0).then(|| random.below(WINDOW_BYTES));
        let mut left = End::new(there.clone(), None);
        let mut right = End::new(back.clone(), leaves_after);
        play(&mut left, &mut right, &mut random, &cuts)
            .map_err(|error| format!("seed {seed}: {error}"))?;
        assert!(there.starts_with(&right.read), "seed {seed}");
        if leaves_after.is_none() {
            assert_eq!(right.read, there, "seed {seed}");
            assert_eq!(left.read, back, "seed {seed}");
        }
    }
    Ok(())
}

// Takes the connections of one side to the other, and cuts them.
struct Network {
    streams: Streams,
    wires: Receiver<UnixStream>,
    used: Sender<UnixStream>,
}

impl Network {
    fn accept(&self) -> Result<UnixStream> {
        let wire = self.wires.recv()?;
        let copy = wire.try_clone()?;
        if let Some(used) = self.streams.accept(OwnedFd::from(wire).into())? {
            self.used.send(used)?;
        }
        Ok(copy)
    }
}

struct Connected {
    network: Network,
    wire: UnixStream,
    opened: UnixStream,
    accepted: UnixStream,
}

fn connected() -> Result<Connected> {
    let (connections, wires) = mpsc::channel();
    let (used, accepted) = mpsc::channel();
    let network = Network {
        streams: Streams::new(4),
        wires,
        used,
    };
    let connect = move || {
        let (left, right) = UnixStream::pair()?;
        connections
            .send(right)
            .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
        Ok(OwnedFd::from(left).into())
    };
    let opened = open(connect()?, connect)?;
    let wire = network.accept()?;
    Ok(Connected {
        network,
        wire,
        opened,
        accepted: accepted.recv()?,
    })
}

#[test]
fn test_a_stream_goes_on_over_another_connection() -> Result {
    let Connected {
        network,
        mut wire,
        mut opened,
        mut accepted,
    } = connected()?;
    let bytes = numbered(4 * WINDOW_BYTES);
    let writer = thread::spawn({
        let bytes = bytes.clone();
        move || -> io::Result<Vec<u8>> {
            opened.write_all(&bytes)?;
            opened.shutdown(Shutdown::Write)?;
            let mut answer = Vec::new();
            opened.read_to_end(&mut answer)?;
            Ok(answer)
        }
    });

    let mut read = Vec::new();
    for _ in 0..3 {
        let mut part = vec![0; WINDOW_BYTES];
        accepted.read_exact(&mut part)?;
        read.extend(part);
        wire.shutdown(Shutdown::Both)?;
        wire = network.accept()?;
    }
    accepted.read_to_end(&mut read)?;
    assert!(read == bytes);
    accepted.write_all(b"all there")?;
    drop(accepted);
    assert_eq!(writer.join_named("writer")??, b"all there");
    network.streams.close();
    Ok(())
}

#[test]
fn test_a_stream_that_the_other_side_no_longer_knows_ends() -> Result {
    let Connected {
        mut network,
        wire,
        mut opened,
        accepted: _accepted,
    } = connected()?;
    network.streams = Streams::new(4);
    wire.shutdown(Shutdown::Both)?;
    network.accept()?;
    let mut rest = Vec::new();
    opened.read_to_end(&mut rest)?;
    assert_eq!(rest, b"");
    assert!(opened.write_all(&numbered(2 * WINDOW_BYTES)).is_err());
    Ok(())
}
