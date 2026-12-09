
use std::{
    io::{self, Read, Write},
    net::{TcpListener, TcpStream, ToSocketAddrs, UdpSocket},
    os::unix::net::UnixStream,
    time::Duration,
};

fn connect(address: &str) -> io::Result<TcpStream> {
    let target = address
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::other("no address"))?;
    let stream = TcpStream::connect_timeout(&target, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(stream)
}

fn message(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
    let mut header = [0; 5];
    stream.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header[1..].try_into().map_err(io::Error::other)?) as usize;
    if !(4..=65536).contains(&length) {
        return Err(io::Error::other("invalid PostgreSQL frame"));
    }
    let mut payload = vec![0; length - 4];
    stream.read_exact(&mut payload)?;
    if header[0] == b'E' {
        return Err(io::Error::other(
            String::from_utf8_lossy(&payload).into_owned(),
        ));
    }
    Ok((header[0], payload))
}

fn query(address: &str) -> io::Result<String> {
    let mut stream = connect(address)?;
    let mut startup = 196608_u32.to_be_bytes().to_vec();
    startup.extend_from_slice(b"user\0capsid\0database\0capsid\0\0");
    stream.write_all(&((startup.len() + 4) as u32).to_be_bytes())?;
    stream.write_all(&startup)?;
    loop {
        if message(&mut stream)?.0 == b'Z' {
            break;
        }
    }
    let sql = b"CREATE TABLE IF NOT EXISTS records (id text PRIMARY KEY); INSERT INTO records VALUES ('capsid-private') ON CONFLICT DO NOTHING; SELECT id FROM records WHERE id='capsid-private'\0";
    stream.write_all(b"Q")?;
    stream.write_all(&((sql.len() + 4) as u32).to_be_bytes())?;
    stream.write_all(sql)?;
    let mut result = None;
    loop {
        let (kind, payload) = message(&mut stream)?;
        if kind == b'D' && payload.len() >= 6 && payload[..2] == [0, 1] {
            let size =
                u32::from_be_bytes(payload[2..6].try_into().map_err(io::Error::other)?) as usize;
            if payload.len() == 6 + size {
                result = Some(String::from_utf8_lossy(&payload[6..]).into_owned());
            }
        }
        if kind == b'Z' {
            break;
        }
    }
    result.ok_or_else(|| io::Error::other("PostgreSQL returned no row"))
}

fn resolver() -> io::Result<String> {
    let config = std::fs::read_to_string("/etc/resolv.conf")?;
    config
        .lines()
        .find_map(|line| line.strip_prefix("nameserver "))
        .map(|address| format!("{}:53", address.trim()))
        .ok_or_else(|| io::Error::other("no nameserver"))
}

fn encode_name(name: &str, out: &mut Vec<u8>) {
    for label in name.trim_end_matches('.').split('.') {
        out.push(label.len() as u8);
        out.extend_from_slice(label.as_bytes());
    }
    out.push(0);
}

// Reads a possibly compressed name at `at`, returning it and the offset past
// it in the record.
fn decode_name(message: &[u8], mut at: usize) -> io::Result<(String, usize)> {
    let invalid = || io::Error::other("invalid DNS name");
    let mut labels = Vec::new();
    let mut end = None;
    for _ in 0..64 {
        let length = *message.get(at).ok_or_else(invalid)? as usize;
        if length == 0 {
            return Ok((labels.join("."), end.unwrap_or(at + 1)));
        }
        if length & 0xc0 == 0xc0 {
            let low = *message.get(at + 1).ok_or_else(invalid)? as usize;
            end.get_or_insert(at + 2);
            at = ((length & 0x3f) << 8) | low;
            continue;
        }
        let label = message.get(at + 1..at + 1 + length).ok_or_else(invalid)?;
        labels.push(String::from_utf8_lossy(label).into_owned());
        at += 1 + length;
    }
    Err(invalid())
}

fn srv(name: &str) -> io::Result<Vec<(String, u16)>> {
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.set_read_timeout(Some(Duration::from_secs(3)))?;
    socket.connect(resolver()?)?;
    let mut query = vec![0x12, 0x34, 0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0];
    encode_name(name, &mut query);
    query.extend_from_slice(&[0, 33, 0, 1]);
    socket.send(&query)?;
    let mut message = vec![0; 4096];
    let length = socket.recv(&mut message)?;
    message.truncate(length);
    let invalid = || io::Error::other("invalid DNS response");
    let count = |at: usize| -> io::Result<usize> {
        Ok(u16::from_be_bytes([
            *message.get(at).ok_or_else(invalid)?,
            *message.get(at + 1).ok_or_else(invalid)?,
        ]) as usize)
    };
    let (questions, answers) = (count(4)?, count(6)?);
    let mut at = 12;
    for _ in 0..questions {
        at = decode_name(&message, at)?.1 + 4;
    }
    let mut records = Vec::new();
    for _ in 0..answers {
        at = decode_name(&message, at)?.1;
        let kind = count(at)?;
        let size = count(at + 8)?;
        let data = at + 10;
        if kind == 33 {
            let port = count(data + 4)? as u16;
            let (target, _) = decode_name(&message, data + 6)?;
            records.push((target, port));
        }
        at = data + size;
    }
    records.sort();
    Ok(records)
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, address] if mode == "resolve" => {
            for address in address.to_socket_addrs()? {
                println!("{}", address.ip());
            }
        }
        [mode, address] if mode == "connect" => {
            connect(address)?;
            println!("connected");
        }
        [mode, address] if mode == "query" => {
            println!("{}", query(address)?);
        }
        [mode, address] if mode == "http" => {
            let mut stream = connect(address)?;
            stream.write_all(b"GET /query HTTP/1.1\r\nHost: api\r\nConnection: close\r\n\r\n")?;
            let mut response = String::new();
            stream.read_to_string(&mut response)?;
            if !response.starts_with("HTTP/1.1 200 ") {
                return Err(io::Error::other(response));
            }
            print!(
                "{}",
                response
                    .split_once("\r\n\r\n")
                    .ok_or_else(|| io::Error::other("invalid HTTP response"))?
                    .1
            );
        }
        [mode, address] if mode == "saturate" => {
            let mut held = Vec::new();
            for _ in 0..16 {
                held.push(connect(address)?);
                std::thread::sleep(Duration::from_millis(100));
            }
            if query(address).is_ok() {
                return Err(io::Error::other("connection limit was not enforced"));
            }
            drop(held);
            for _ in 0..30 {
                if let Ok(row) = query(address) {
                    println!("saturated-and-recovered: {row}");
                    return Ok(());
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            return Err(io::Error::other("connection capacity was not released"));
        }
        [mode, address] if mode == "hold" => {
            let held = (0..16)
                .map(|_| connect(address))
                .collect::<io::Result<Vec<_>>>()?;
            println!("capacity-held");
            io::stdout().flush()?;
            io::stdin().read_exact(&mut [0])?;
            drop(held);
        }
        [mode, address] if mode == "serve" => {
            let listener = TcpListener::bind("0.0.0.0:8080")?;
            println!("api-ready");
            for incoming in listener.incoming() {
                let mut stream = incoming?;
                stream.set_read_timeout(Some(Duration::from_secs(3)))?;
                let mut request = [0; 1024];
                if !matches!(stream.read(&mut request), Ok(size) if size > 0) {
                    continue;
                }
                let (status, body) = match query(address) {
                    Ok(row) => ("200 OK", format!("{row}\n")),
                    Err(error) => ("503 Service Unavailable", format!("{error}\n")),
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        }
        // Answers every request with the value of an environment variable,
        // so that a caller can tell the replicas apart.
        [mode, variable] if mode == "echo" => {
            let body = format!("{}\n", std::env::var(variable).unwrap_or_default());
            let listener = TcpListener::bind("0.0.0.0:8080")?;
            for incoming in listener.incoming() {
                let mut stream = incoming?;
                stream.set_read_timeout(Some(Duration::from_secs(3)))?;
                let mut request = [0; 1024];
                if !matches!(stream.read(&mut request), Ok(size) if size > 0) {
                    continue;
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        }
        // Answers each request with its method, target, and the caller its
        // worker named, so a caller can see what the HTTP rules passed on.
        [mode] if mode == "reflect" => {
            let listener = TcpListener::bind("0.0.0.0:8080")?;
            for incoming in listener.incoming() {
                let mut stream = incoming?;
                stream.set_read_timeout(Some(Duration::from_secs(3)))?;
                let mut request = [0; 4096];
                let Ok(size) = stream.read(&mut request) else {
                    continue;
                };
                let request = String::from_utf8_lossy(&request[..size]);
                let line = request.lines().next().unwrap_or_default();
                let target: Vec<_> = line.split(' ').take(2).collect();
                let caller = request
                    .lines()
                    .find_map(|header| header.strip_prefix("capsid-caller: "))
                    .unwrap_or("none");
                let body = format!("{} {caller}\n", target.join(" "));
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        }
        // Sends one request with a forged caller header and prints the
        // response status and body.
        [mode, method, address, path] if mode == "request" => {
            let mut stream = connect(address)?;
            write!(
                stream,
                "{method} {path} HTTP/1.1\r\nHost: api\r\ncapsid-caller: workload/forged\r\nConnection: close\r\n\r\n"
            )?;
            let mut response = String::new();
            stream.read_to_string(&mut response)?;
            let status = response.split(' ').nth(1).unwrap_or("none");
            let body = response.split_once("\r\n\r\n").map_or("", |(_, body)| body);
            print!("{status} {body}");
        }
        // A GET to the guest API; prints the status and the body.
        [mode, path] if mode == "api" => {
            let request = format!("GET /v1{path} HTTP/1.1\r\nHost: capsid\r\nConnection: close\r\n\r\n");
            let mut response = String::new();
            match UnixStream::connect("/run/capsid/capsid.sock") {
                Ok(mut stream) => {
                    stream.set_read_timeout(Some(Duration::from_secs(40)))?;
                    stream.write_all(request.as_bytes())?;
                    stream.read_to_string(&mut response)?;
                }
                Err(_) => {
                    let mut stream = connect("127.0.0.1:7377")?;
                    stream.set_read_timeout(Some(Duration::from_secs(40)))?;
                    stream.write_all(request.as_bytes())?;
                    stream.read_to_string(&mut response)?;
                }
            }
            let status = response.split(' ').nth(1).unwrap_or("none");
            let body = response.split_once("\r\n\r\n").map_or("", |(_, body)| body);
            print!("{status} {body}");
        }
        // Asks the guest's resolver for NAME's SRV records; prints each
        // target and port.
        [mode, name] if mode == "srv" => {
            for (target, port) in srv(name)? {
                println!("{target} {port}");
            }
        }
        _ => {
            return Err(io::Error::other(
                "expected resolve, connect, query, or serve and HOST:PORT, echo and a variable, reflect, request METHOD HOST:PORT PATH, api PATH, or srv NAME",
            ));
        }
    }
    Ok(())
}
