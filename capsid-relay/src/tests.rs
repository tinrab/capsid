use std::os::{fd::OwnedFd, unix::net::UnixStream};

use super::*;

fn socket(stream: UnixStream) -> Socket {
    OwnedFd::from(stream).into()
}

#[test]
fn test_half_close_preserves_full_request_and_reverse_response() -> io::Result<()> {
    let (mut client, left) = UnixStream::pair()?;
    let (right, mut server) = UnixStream::pair()?;
    let (host_wire, guest_wire) = UnixStream::pair()?;
    let stop = StopFlag::default();
    let guest_stop = stop.clone();
    let host = thread::spawn(move || relay(socket(left), socket(host_wire), stop));
    let guest = thread::spawn(move || relay(socket(right), socket(guest_wire), guest_stop));
    let producer = thread::spawn(move || -> io::Result<Vec<u8>> {
        client.write_all(&vec![17; 256 * 1024])?;
        client.shutdown(Shutdown::Write)?;
        let mut response = Vec::new();
        client.read_to_end(&mut response)?;
        Ok(response)
    });
    let mut request = Vec::new();
    server.read_to_end(&mut request)?;
    assert_eq!(request, vec![17; 256 * 1024]);
    server.write_all(b"response after request EOF")?;
    server.shutdown(Shutdown::Write)?;
    assert_eq!(
        producer.join_named("producer")??,
        b"response after request EOF"
    );
    host.join_named("relay")??;
    guest.join_named("guest relay")??;
    Ok(())
}
