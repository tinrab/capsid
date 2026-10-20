//! Trusted network acceptance workload, packaged through the normal OCI builder.

use std::{
    fs,
    io::{self, Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, UdpSocket},
    path::Path,
    thread,
    time::{Duration, Instant},
};

const ADDRESS: IpAddr = IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34));

fn tcp(timeout: Duration) -> io::Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&SocketAddr::new(ADDRESS, 18080), timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    Ok(stream)
}

fn probe() -> io::Result<()> {
    let mut stream = tcp(Duration::from_secs(3))?;
    stream.write_all(b"P")?;
    let mut reply = [0; 2];
    stream.read_exact(&mut reply)?;
    if &reply != b"OK" {
        return Err(io::Error::other("invalid fixture reply"));
    }
    println!("{{\"ok\":true}}");
    Ok(())
}

fn connections(count: usize) -> io::Result<()> {
    let mut streams = Vec::new();
    for _ in 0..count {
        if let Ok(mut stream) = tcp(Duration::from_millis(15)) {
            stream.write_all(b"H")?;
            streams.push(stream);
        }
    }
    let summary = format!("{{\"requested\":{count},\"connected\":{}}}", streams.len());
    fs::write("/tmp/net-open", &summary)?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && !Path::new("/tmp/net-release").exists() {
        thread::sleep(Duration::from_millis(20));
    }
    println!("{summary}");
    Ok(())
}

fn churn() -> io::Result<()> {
    let started = Instant::now();
    let mut succeeded = 0;
    for _ in 0..5000 {
        if let Ok(mut stream) = tcp(Duration::from_millis(1)) {
            stream.set_read_timeout(Some(Duration::from_secs(1)))?;
            stream.set_write_timeout(Some(Duration::from_secs(1)))?;
            stream.write_all(b"P")?;
            let mut reply = [0; 2];
            stream.read_exact(&mut reply)?;
            if &reply != b"OK" {
                return Err(io::Error::other("invalid churn reply"));
            }
            succeeded += 1;
        }
    }
    println!(
        "{{\"attempts\":5000,\"succeeded\":{succeeded},\"seconds\":{}}}",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

fn flood(size: usize, paced: bool, receive: bool) -> io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect(SocketAddr::new(ADDRESS, 18081))?;
    socket.set_read_timeout(Some(Duration::from_millis(100)))?;
    let count = if paced { 50000_u32 } else { 200000_u32 };
    let started = Instant::now();
    let mut bytes = 0;
    let mut packets = 0;
    if receive {
        let mut request = vec![b'R', u8::from(paced)];
        request.extend_from_slice(&(size as u16).to_be_bytes());
        request.extend_from_slice(&count.to_be_bytes());
        socket.send(&request)?;
        let mut buffer = [0; 2048];
        while started.elapsed() < Duration::from_secs(5) {
            match socket.recv(&mut buffer) {
                Ok(length) => {
                    packets += 1;
                    bytes += length;
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) => {}
                Err(error) => return Err(error),
            }
        }
    } else {
        let data = vec![b'S'; size];
        for index in 0..count {
            socket.send(&data)?;
            packets += 1;
            bytes += size;
            if paced && index % 16 == 15 {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
    println!(
        "{{\"packets\":{packets},\"bytes\":{bytes},\"seconds\":{}}}",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("probe") => probe(),
        Some("churn") => churn(),
        Some("connections") => connections(
            args.get(2)
                .ok_or_else(|| io::Error::other("missing connection count"))?
                .parse()
                .map_err(io::Error::other)?,
        ),
        Some("send-packets") => flood(64, false, false),
        Some("send-bytes") => flood(1400, true, false),
        Some("receive-packets") => flood(64, false, true),
        Some("receive-bytes") => flood(1400, true, true),
        _ => Err(io::Error::other("unknown fixture mode")),
    }
}
