use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use cell_protocol::{
    ReadinessProbe,
    readiness::{CheckResult, Status},
};
use cell_relay::StopFlag;

const STALE_MARGIN: Duration = Duration::from_millis(200);

const MAX_HEADERS: usize = 8192;

#[derive(Default)]
struct Observation {
    status: Status,
    checked_at: Option<Instant>,
}

pub(crate) struct Monitor {
    state: Arc<Mutex<Observation>>,
    stop: StopFlag,
    worker: Option<JoinHandle<()>>,
    stale_after: Duration,
}

impl Monitor {
    pub fn start(probe: &ReadinessProbe) -> io::Result<Option<Self>> {
        let ReadinessProbe::Http {
            port,
            path,
            interval_ms,
            timeout_ms,
            success_threshold,
            failure_threshold,
        } = probe
        else {
            return Ok(None);
        };
        let (port, path) = (*port, path.clone());
        let (success_threshold, failure_threshold) = (*success_threshold, *failure_threshold);
        let interval = Duration::from_millis(*interval_ms);
        let timeout = Duration::from_millis(*timeout_ms);
        let state = Arc::new(Mutex::new(Observation::default()));
        let stop = StopFlag::new();
        let (output, stopped) = (Arc::clone(&state), stop.clone());
        let worker = thread::Builder::new()
            .name("http-readiness".into())
            .stack_size(128 * 1024)
            .spawn(move || {
                while !stopped.is_stopped() {
                    let started = Instant::now();
                    let result = check(port.get(), &path, timeout);
                    let Ok(mut state) = output.lock() else {
                        return;
                    };
                    state
                        .status
                        .observe(result, success_threshold, failure_threshold);
                    state.checked_at = Some(Instant::now());
                    drop(state);
                    // park is interrupted by Drop; there is never a queue of checks.
                    while !stopped.is_stopped() {
                        let remaining = interval.saturating_sub(started.elapsed());
                        if remaining.is_zero() {
                            break;
                        }

                        thread::park_timeout(remaining);
                    }
                }
            })?;
        Ok(Some(Self {
            state,
            stop,
            worker: Some(worker),
            stale_after: interval + timeout + STALE_MARGIN,
        }))
    }

    pub fn status(&self) -> Status {
        if self.worker.as_ref().is_some_and(JoinHandle::is_finished) {
            return unavailable(CheckResult::WorkerStopped);
        }

        let Ok(state) = self.state.lock() else {
            return unavailable(CheckResult::WorkerStopped);
        };
        if state
            .checked_at
            .is_some_and(|last| last.elapsed() > self.stale_after)
        {
            return unavailable(CheckResult::Stale);
        }
        state.status.clone()
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.stop.stop();
        if let Some(worker) = self.worker.take() {
            worker.thread().unpark();
            // At most one in-flight operation remains, bounded by its whole-check
            // deadline. The host stop deadline independently fences the VM.
            let _ = worker.join();
        }
    }
}

fn unavailable(result: CheckResult) -> Status {
    Status {
        last_result: Some(result),
        ..Status::default()
    }
}

fn check(port: u16, path: &str, timeout: Duration) -> CheckResult {
    let deadline = Instant::now() + timeout;
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let result = (|| -> io::Result<CheckResult> {
        let mut stream = TcpStream::connect_timeout(&address, timeout)?;
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nUser-Agent: cell-readiness/1\r\n\r\n"
        );
        let mut sent = 0;
        while sent < request.len() {
            stream.set_write_timeout(Some(remaining(deadline)?))?;
            let count = stream.write(&request.as_bytes()[sent..])?;
            if count == 0 {
                return Ok(CheckResult::ConnectionFailed);
            }

            sent += count;
        }

        let mut headers = Vec::with_capacity(1024);
        let mut chunk = [0; 512];
        loop {
            stream.set_read_timeout(Some(remaining(deadline)?))?;
            let count = stream.read(&mut chunk)?;
            if count == 0 {
                return Ok(CheckResult::InvalidResponse);
            }

            headers.extend_from_slice(&chunk[..count]);
            if let Some(result) = parse_headers(&headers) {
                return Ok(result);
            }
            if headers.len() >= MAX_HEADERS {
                return Ok(CheckResult::InvalidResponse);
            }
        }
    })();
    match result {
        Ok(result) => result,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            CheckResult::Timeout
        }
        Err(_) => CheckResult::ConnectionFailed,
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|value| !value.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "readiness deadline"))
}

fn parse_headers(bytes: &[u8]) -> Option<CheckResult> {
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut fields);
    match response.parse(bytes) {
        Ok(httparse::Status::Partial) => None,
        Ok(httparse::Status::Complete(end))
            if end <= MAX_HEADERS && matches!(response.version, Some(0 | 1)) =>
        {
            Some(match response.code {
                Some(200..=299) => CheckResult::Success,
                Some(code @ 100..=599) => CheckResult::HttpStatus { code },
                _ => CheckResult::InvalidResponse,
            })
        }
        _ => Some(CheckResult::InvalidResponse),
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    fn server(response: &[u8], trickle: bool) -> io::Result<(u16, JoinHandle<()>)> {
        let response = response.to_owned();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let port = listener.local_addr()?.port();
        let worker = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                let mut request = [0; 4096];
                let _ = stream.read(&mut request);
                for chunk in response.chunks(if trickle { 1 } else { response.len() }) {
                    if stream.write_all(chunk).is_err() {
                        break;
                    }
                    if trickle {
                        thread::sleep(Duration::from_millis(20));
                    }
                }
            }
        });
        Ok((port, worker))
    }

    #[test]
    fn test_http_checks_reject_redirects_invalid_headers_and_oversized_responses() -> io::Result<()>
    {
        for (bytes, expected) in [
            (
                b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n".as_slice(),
                CheckResult::Success,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\n\n".as_slice(),
                CheckResult::Success,
            ),
            (
                b"HTTP/1.1 200 OK\r\nX_Health: good\r\n\r\n".as_slice(),
                CheckResult::Success,
            ),
            (
                b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/\r\n\r\n".as_slice(),
                CheckResult::HttpStatus { code: 302 },
            ),
            (
                b"HTTP/1.1 200 OK\r\nmissing-colon\r\n\r\n".as_slice(),
                CheckResult::InvalidResponse,
            ),
        ] {
            let (port, worker) = server(bytes, false)?;
            assert_eq!(check(port, "/health", Duration::from_secs(1)), expected);
            worker
                .join()
                .map_err(|_| io::Error::other("fixture panicked"))?;
        }
        assert_eq!(
            parse_headers(b"not-http\r\n\r\n"),
            Some(CheckResult::InvalidResponse)
        );
        let mut oversized = b"HTTP/1.1 200 OK\r\nX-Large: ".to_vec();
        oversized.extend_from_slice(&[b'x'; 9000]);
        oversized.extend_from_slice(b"\r\n\r\n");
        let (port, worker) = server(&oversized, false)?;
        assert_eq!(
            check(port, "/", Duration::from_secs(1)),
            CheckResult::InvalidResponse
        );
        worker
            .join()
            .map_err(|_| io::Error::other("fixture panicked"))?;
        Ok(())
    }

    #[test]
    fn test_stale_success_cannot_report_readiness() {
        let monitor = Monitor {
            state: Arc::new(Mutex::new(Observation {
                status: Status::file(true),
                checked_at: Some(Instant::now() - Duration::from_secs(1)),
            })),
            stop: StopFlag::new(),
            worker: None,
            stale_after: Duration::from_millis(100),
        };
        assert_eq!(monitor.status().last_result, Some(CheckResult::Stale));
        assert!(!monitor.status().ready);
    }

    #[test]
    fn test_interrupted_sleep_does_not_start_checks_before_the_interval() -> io::Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let port = listener.local_addr()?.port();
        let (send, receive) = std::sync::mpsc::channel();
        let server = thread::spawn(move || {
            for _ in 0..2 {
                let Ok((mut socket, _)) = listener.accept() else {
                    return;
                };
                let _ = send.send(Instant::now());
                let mut request = [0; 4096];
                let _ = socket.read(&mut request);
                let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
            }
        });
        let probe: ReadinessProbe = serde_json::from_value(serde_json::json!({"kind":"http","port":port,"path":"/", "interval_ms":300,"timeout_ms":50})).map_err(io::Error::other)?;
        let monitor = Monitor::start(&probe)?.ok_or_else(|| io::Error::other("missing monitor"))?;
        let first = receive
            .recv_timeout(Duration::from_secs(2))
            .map_err(io::Error::other)?;
        thread::sleep(Duration::from_millis(20));
        if let Some(worker) = &monitor.worker {
            worker.thread().unpark();
        }
        let second = receive
            .recv_timeout(Duration::from_secs(2))
            .map_err(io::Error::other)?;
        drop(monitor);
        server
            .join()
            .map_err(|_| io::Error::other("fixture panicked"))?;
        assert!(second.duration_since(first) >= Duration::from_millis(250));
        Ok(())
    }

    #[test]
    fn test_slow_trickles_share_one_absolute_deadline() -> io::Result<()> {
        let (port, worker) = server(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", true)?;
        let start = Instant::now();
        assert_eq!(
            check(port, "/", Duration::from_millis(100)),
            CheckResult::Timeout
        );
        assert!(start.elapsed() < Duration::from_millis(500));
        worker
            .join()
            .map_err(|_| io::Error::other("fixture panicked"))?;
        Ok(())
    }
}
