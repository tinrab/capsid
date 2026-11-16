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
    let stop = Arc::new(AtomicBool::new(false));
    let guest_stop = Arc::clone(&stop);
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
        producer
            .join()
            .map_err(|_| io::Error::other("producer panicked"))??,
        b"response after request EOF"
    );
    host.join()
        .map_err(|_| io::Error::other("relay panicked"))??;
    guest
        .join()
        .map_err(|_| io::Error::other("guest relay panicked"))??;
    Ok(())
}

#[test]
fn test_cancellation_interrupts_two_idle_directions() -> io::Result<()> {
    let (_client, left) = UnixStream::pair()?;
    let (right, _server) = UnixStream::pair()?;
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let worker = thread::spawn(move || relay(socket(left), socket(right), flag));
    thread::sleep(Duration::from_millis(50));
    assert!(!worker.is_finished());
    let started = Instant::now();
    stop.store(true, Ordering::Release);
    let result = worker
        .join()
        .map_err(|_| io::Error::other("relay panicked"))?;
    assert!(result.is_err());
    assert!(started.elapsed() < Duration::from_secs(2));
    Ok(())
}

#[test]
fn test_partial_handshake_bytes_do_not_extend_absolute_deadline() -> io::Result<()> {
    let (source, mut client) = UnixStream::pair()?;
    let writer = thread::spawn(move || {
        for _ in 0..20 {
            if client.write_all(&[0]).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(200));
        }
    });
    let mut handshake = Handshake::new(socket(source));
    let started = Instant::now();
    let result = handshake.read_exact(&mut [0; 20]);
    assert!(result.is_err());
    assert!(started.elapsed() < Duration::from_secs(3));
    drop(handshake);
    writer
        .join()
        .map_err(|_| io::Error::other("writer panicked"))?;
    Ok(())
}

#[test]
fn test_connection_limit_includes_workers_that_are_waiting_for_input() -> io::Result<()> {
    let mut pool = Connections::default();
    for _ in 0..MAX_CONNECTIONS {
        assert!(pool.spawn(|stop| {
            while !stop.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        })?);
    }
    assert!(!pool.spawn(|_| Ok(()))?);
    let started = Instant::now();
    drop(pool);
    assert!(started.elapsed() < Duration::from_secs(2));
    Ok(())
}
