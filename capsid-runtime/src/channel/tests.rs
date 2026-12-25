use std::{
    fs,
    os::unix::{fs::symlink, net::UnixListener},
    time::Duration,
};

use capsid_core::testing::Result;
use capsid_protocol::{boot::guest_socket, ports};

use super::Channel;

#[test]
fn test_a_link_in_the_channel_leads_nowhere() -> Result {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().join("channel");
    fs::create_dir(&directory)?;
    let other = temporary.path().join("host.sock");
    let _listener = UnixListener::bind(&other)?;
    let socket = guest_socket(&directory, ports::GUEST);
    symlink(&other, &socket)?;
    let channel = Channel::Unix {
        directory: directory.clone(),
    };
    assert!(
        channel
            .connect(ports::GUEST, Duration::from_secs(1))
            .is_err()
    );

    fs::remove_file(&socket)?;
    let _guest = UnixListener::bind(&socket)?;
    channel.connect(ports::GUEST, Duration::from_secs(1))?;
    Ok(())
}
