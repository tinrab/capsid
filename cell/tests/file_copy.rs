//! Treat the daemon's opaque guest stream as hostile when publishing host files.

use std::{
    fs,
    io::{self, Read, Write},
    os::unix::net::UnixListener,
    thread,
};

use cell::{api::CopyRequest, client::Client, domain::RequestId};
use cell_files::{Root, Snapshot};
use cell_protocol::{
    copy::{Ack, Action, Receipt, Response},
    read_frame, write_frame,
};

#[tokio::test]
async fn a_peer_cannot_substitute_a_source_basename_to_overwrite_another_host_file()
-> io::Result<()> {
    let state = tempfile::tempdir()?;
    let malicious = state.path().join("malicious");
    fs::create_dir(&malicious)?;
    fs::write(malicious.join("sentinel"), b"attacker replacement")?;
    let output = state.path().join("output");
    fs::create_dir(&output)?;
    fs::write(output.join("sentinel"), b"untouched host data")?;
    let snapshot = Snapshot::capture(&Root::open(&malicious)?, b"sentinel", state.path())?;
    let socket = state.path().join("api.sock");
    let listener = UnixListener::bind(&socket)?;
    let server = thread::spawn(move || -> io::Result<()> {
        let (mut stream, request) = connection(&listener)?;
        snapshot.send(&mut stream)?;
        let _ = write_frame(
            &mut stream,
            &Response::Complete {
                receipt: Receipt {
                    request_id: request.request_id.to_string(),
                    identity: snapshot.tree().identity()?,
                    entries: snapshot.tree().entries.len(),
                    bytes: snapshot.size_bytes(),
                },
            },
        );
        Ok(())
    });
    let result = Client::new(socket)
        .copy_out(
            "/v1/instances/test/files",
            RequestId::new(),
            None,
            b"/expected".to_vec(),
            &output,
        )
        .await;
    assert!(result.is_err());
    assert_eq!(fs::read(output.join("sentinel"))?, b"untouched host data");
    assert!(!output.join("expected").exists());
    server
        .join()
        .map_err(|_| io::Error::other("test peer stopped unexpectedly"))??;
    Ok(())
}

#[tokio::test]
async fn upload_sender_runs_outside_runtime_threads_and_receives_a_confirmed_result()
-> io::Result<()> {
    let state = tempfile::tempdir()?;
    let source = state.path().join("source");
    fs::write(&source, vec![17; 8 * 1024 * 1024])?;
    let scratch = tempfile::tempdir()?;
    let socket = state.path().join("api.sock");
    let listener = UnixListener::bind(&socket)?;
    let server = thread::spawn(move || -> io::Result<()> {
        let (mut stream, request) = connection(&listener)?;
        let snapshot = Snapshot::receive(&mut stream, scratch.path())?;
        assert_eq!(snapshot.size_bytes(), 8 * 1024 * 1024);
        assert!(
            matches!(request.action, Action::Upload { identity, .. } if identity == snapshot.tree().identity().unwrap_or_default())
        );
        let receipt = Receipt {
            request_id: request.request_id.to_string(),
            identity: snapshot.tree().identity()?,
            entries: snapshot.tree().entries.len(),
            bytes: snapshot.size_bytes(),
        };
        write_frame(&mut stream, &Response::Complete { receipt })?;
        let ack: Ack = read_frame(&mut stream)?;
        assert_eq!(ack.request_id, request.request_id.to_string());
        Ok(())
    });
    let receipt = Client::new(socket)
        .copy_into(
            "/v1/instances/test/files",
            RequestId::new(),
            None,
            &source,
            b"/target".to_vec(),
        )
        .await?;
    assert_eq!(receipt.bytes, 8 * 1024 * 1024);
    server
        .join()
        .map_err(|_| io::Error::other("test upload peer stopped unexpectedly"))??;
    Ok(())
}

#[tokio::test]
async fn receiver_rejection_cancels_a_backpressured_upload_without_hiding_its_diagnostic()
-> io::Result<()> {
    let state = tempfile::tempdir()?;
    let source = state.path().join("source");
    fs::write(&source, vec![0; 8 * 1024 * 1024])?;
    let socket = state.path().join("api.sock");
    let listener = UnixListener::bind(&socket)?;
    let server = thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = connection(&listener)?;
        let header: serde_json::Value = read_frame(&mut stream)?;
        assert_eq!(header["kind"], "header");
        write_frame(
            &mut stream,
            &Response::Rejected {
                message: "test receiver has no free space".into(),
            },
        )?;
        let mut discarded = 0;
        let mut bytes = [0; 4096];
        loop {
            let count = stream.read(&mut bytes)?;
            if count == 0 {
                break;
            }
            discarded += count;
        }
        assert!(
            discarded < 8 * 1024 * 1024,
            "producer continued sending after rejection"
        );
        Ok(())
    });
    let result = Client::new(socket)
        .copy_into(
            "/v1/instances/test/files",
            RequestId::new(),
            None,
            &source,
            b"/target".to_vec(),
        )
        .await;
    let error = result
        .err()
        .ok_or_else(|| io::Error::other("rejected upload unexpectedly succeeded"))?;
    assert!(
        error
            .to_string()
            .contains("test receiver has no free space"),
        "{error}"
    );
    server
        .join()
        .map_err(|_| io::Error::other("test rejecting peer stopped unexpectedly"))??;
    Ok(())
}

fn connection(
    listener: &UnixListener,
) -> io::Result<(std::os::unix::net::UnixStream, CopyRequest)> {
    let (mut stream, _) = listener.accept()?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(std::time::Duration::from_secs(5)))?;
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        header.extend(byte);
        if header.len() > 65536 {
            return Err(io::Error::other("oversized test request"));
        }
    }
    let header = std::str::from_utf8(&header).map_err(io::Error::other)?;
    let length = header
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .ok_or_else(|| io::Error::other("missing request length"))?
        .1
        .trim()
        .parse::<usize>()
        .map_err(io::Error::other)?;
    if length > 65536 {
        return Err(io::Error::other("oversized test body"));
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body)?;
    let request: CopyRequest = serde_json::from_slice(&body).map_err(io::Error::other)?;
    stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: cell-files-v1\r\n\r\n")?;
    Ok((stream, request))
}
