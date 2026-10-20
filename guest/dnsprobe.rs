//! Trusted acceptance client, packaged as an application in the DNS OCI fixture.

use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, UdpSocket},
    path::Path,
    thread,
    time::{Duration, Instant},
};

const DNS: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 30, 0, 1)), 53);
const TIMEOUT: Duration = Duration::from_secs(3);

fn query(name: &str, id: u16) -> Vec<u8> {
    let mut packet = vec![0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    packet[..2].copy_from_slice(&id.to_be_bytes());
    for label in name.split('.') {
        assert!(!label.is_empty() && label.len() <= 63);
        packet.push(label.len() as u8);
        packet.extend_from_slice(label.as_bytes());
    }
    packet.extend_from_slice(&[0, 0, 1, 0, 1]);
    packet
}

fn lookup(name: &str) -> io::Result<()> {
    let packet = query(name, 0x1234);
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect(DNS)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.send(&packet)?;
    let mut buffer = vec![0; 65535];
    let count = socket.recv(&mut buffer)?;
    buffer.truncate(count);
    let fallback = count >= 12 && buffer[2] & 2 != 0;
    if fallback {
        let mut tcp = TcpStream::connect_timeout(&DNS, TIMEOUT)?;
        tcp.set_read_timeout(Some(TIMEOUT))?;
        tcp.set_write_timeout(Some(TIMEOUT))?;
        tcp.write_all(&(packet.len() as u16).to_be_bytes())?;
        tcp.write_all(&packet)?;
        let mut size = [0; 2];
        tcp.read_exact(&mut size)?;
        buffer.resize(u16::from_be_bytes(size) as usize, 0);
        tcp.read_exact(&mut buffer)?;
    }
    if buffer.len() < 12
        || buffer[..2] != packet[..2]
        || buffer[2] & 0x82 != 0x80
        || buffer[3] & 15 != 0
        || buffer[6..8] == [0, 0]
        || !buffer.ends_with(&[93, 184, 216, 34])
    {
        return Err(io::Error::other(format!(
            "invalid fixture answer: {buffer:?}"
        )));
    }
    println!(
        "{{\"ok\":true,\"client_tcp_fallback\":{fallback},\"bytes\":{}}}",
        buffer.len()
    );
    Ok(())
}

fn pressure() -> io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect(DNS)?;
    socket.set_read_timeout(Some(Duration::from_millis(100)))?;
    for id in 0..64 {
        socket.send(&query(&format!("pressure-{id}.cell.test"), id))?;
    }
    let deadline = Instant::now() + TIMEOUT;
    let mut replies = BTreeSet::new();
    let mut rejected = 0;
    let mut packet = [0; 4096];
    while Instant::now() < deadline {
        match socket.recv(&mut packet) {
            Ok(count) if count >= 12 => {
                let id = u16::from_be_bytes([packet[0], packet[1]]);
                if replies.insert(id) && packet[3] & 15 != 0 {
                    rejected += 1;
                }
            }
            Ok(_) => return Err(io::Error::other("short DNS response")),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(error) => return Err(error),
        }
    }
    println!(
        "{{\"sent\":64,\"replies\":{},\"rejected\":{rejected}}}",
        replies.len()
    );
    Ok(())
}

fn hold() -> io::Result<()> {
    let mut sockets = Vec::new();
    for _ in 0..32 {
        match TcpStream::connect_timeout(&DNS, Duration::from_millis(100)) {
            Ok(mut socket) => {
                // An incomplete length prefix keeps an accepted DNS request open.
                socket.write_all(&[0])?;
                sockets.push(socket);
            }
            Err(error) if error.kind() == io::ErrorKind::TimedOut => break,
            Err(error) => return Err(error),
        }
    }
    fs::write("/tmp/dns-held", sockets.len().to_string())?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && !Path::new("/tmp/dns-release").exists() {
        thread::sleep(Duration::from_millis(20));
    }
    println!("{{\"held\":{}}}", sockets.len());
    Ok(())
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("lookup") if args.len() == 3 => lookup(&args[2]),
        Some("pressure") => pressure(),
        Some("hold") => hold(),
        _ => Err(io::Error::other("use lookup NAME, pressure, or hold")),
    }
}
