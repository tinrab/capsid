use std::{
    fs,
    io::{Read as _, Write as _},
    os::unix::net::UnixStream,
    path::PathBuf,
    thread,
    time::Duration,
};

use capsid_core::testing::Result;
use capsid_protocol::{boot::guest_socket, ports};
use rustix::process::geteuid;
use tempfile::TempDir;

use super::{Channel, Switchboard};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

struct Guest {
    _temporary: TempDir,

    _switchboard: Switchboard,

    directory: PathBuf,

    channel: Channel,
}

impl Guest {
    fn create() -> Result<Self> {
        let temporary = tempfile::tempdir()?;
        let directory = temporary.path().join("channel");
        let calls = temporary.path().join("calls.sock");
        fs::create_dir(&directory)?;
        Ok(Self {
            _switchboard: Switchboard::open(&directory, geteuid().as_raw(), &calls)?,
            channel: Channel::Unix {
                directory: directory.clone(),
                calls,
            },
            directory,
            _temporary: temporary,
        })
    }

    fn dial(&self) -> Result<UnixStream> {
        Ok(UnixStream::connect(guest_socket(
            &self.directory,
            ports::GUEST,
        ))?)
    }
}

#[test]
fn test_a_caller_reaches_the_agent_that_dialed() -> Result {
    let guest = Guest::create()?;
    assert!(
        guest
            .channel
            .connect(ports::GUEST, CONNECT_TIMEOUT)
            .is_err()
    );

    let mut agent = guest.dial()?;
    let mut caller = guest.channel.connect(ports::GUEST, CONNECT_TIMEOUT)?;
    caller.write_all(b"ask")?;
    let mut asked = [0; 3];
    agent.read_exact(&mut asked)?;
    assert_eq!(&asked, b"ask");
    Ok(())
}

#[test]
fn test_a_caller_waits_for_an_agent_that_was_cut() -> Result {
    let guest = Guest::create()?;
    drop(guest.dial()?);
    let channel = guest.channel.clone();
    let caller = thread::spawn(move || channel.connect(ports::GUEST, CONNECT_TIMEOUT).map(drop));
    let _agent = guest.dial()?;
    caller.join().map_err(|_| "the caller panicked")??;
    Ok(())
}
