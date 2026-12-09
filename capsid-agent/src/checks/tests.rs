use std::{net::TcpListener, sync::mpsc};

use capsid_core::thread::JoinExt as _;
use capsid_guest::{Error, Result};
use capsid_protocol::HttpProbe;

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
fn test_http_checks_reject_redirects_invalid_headers_and_oversized_responses() -> Result<()> {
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
        worker.join_named("fixture")?;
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
    worker.join_named("fixture")?;
    Ok(())
}

#[test]
fn test_stale_success_cannot_report_readiness() -> Result<()> {
    let checked_at = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .ok_or_else(|| Error::internal("the clock started less than a second ago"))?;
    let monitor = Monitor {
        state: Arc::new(Mutex::new(Observation {
            status: Status::file(true),
            checked_at: Some(checked_at),
        })),
        stop: StopFlag::default(),
        worker: None,
        stale_after: Duration::from_millis(100),
    };
    assert_eq!(monitor.status().last_result, Some(CheckResult::Stale));
    assert!(!monitor.status().ready);
    Ok(())
}

#[test]
fn test_interrupted_sleep_does_not_start_checks_before_the_interval() -> Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let (send, receive) = mpsc::channel();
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
    let probe: HttpProbe = serde_json::from_value(
        serde_json::json!({"port":port,"path":"/", "interval_ms":300,"timeout_ms":50}),
    )
    .map_err(io::Error::other)?;
    let target = Target::Http {
        port,
        path: "/".into(),
    };
    let monitor = Monitor::start(target, probe.timing)?;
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
    server.join_named("fixture")?;
    assert!(second.duration_since(first) >= Duration::from_millis(250));
    Ok(())
}

#[test]
fn test_slow_trickles_share_one_absolute_deadline() -> Result<()> {
    let (port, worker) = server(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", true)?;
    let start = Instant::now();
    assert_eq!(
        check(port, "/", Duration::from_millis(100)),
        CheckResult::Timeout
    );
    assert!(start.elapsed() < Duration::from_millis(500));
    worker.join_named("fixture")?;
    Ok(())
}

#[test]
fn test_tcp_checks_succeed_only_while_the_port_listens() -> Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    assert_eq!(
        connect(port, Duration::from_millis(500)),
        CheckResult::Success
    );
    drop(listener);
    assert_eq!(
        connect(port, Duration::from_millis(500)),
        CheckResult::ConnectionFailed
    );
    Ok(())
}

#[test]
fn test_a_command_check_counts_its_exit_and_ignores_an_overrun_one() {
    let timing = Timing {
        interval_ms: 1_000,
        timeout_ms: 500,
        success_threshold: 1,
        failure_threshold: 2,
    };
    let mut command = CommandCheck::new(vec!["/bin/true".into()], timing);
    let pid = Pid::from_raw(4242);
    assert!(!command.exited(pid, ExitOutcome::Code(0)));
    for outcome in [ExitOutcome::Code(1), ExitOutcome::Signal(9)] {
        command.running = Some(Running {
            process: Process::tracked(pid),
            deadline: Instant::now() + Duration::from_secs(1),
            timed_out: false,
        });
        assert!(command.exited(pid, outcome));
    }
    assert!(command.status.failed(timing.failure_threshold));
    assert_eq!(
        command.status.last_result,
        Some(CheckResult::CommandFailed {
            outcome: ExitOutcome::Signal(9)
        })
    );

    // An overrun command was already counted as a timeout when it was killed.
    command.running = Some(Running {
        process: Process::tracked(pid),
        deadline: Instant::now(),
        timed_out: true,
    });
    assert!(command.exited(pid, ExitOutcome::Code(0)));
    assert!(!command.status.ready);
    command.running = Some(Running {
        process: Process::tracked(pid),
        deadline: Instant::now(),
        timed_out: false,
    });
    assert!(command.exited(pid, ExitOutcome::Code(0)));
    assert!(command.status.ready);
}
