use std::{collections::BTreeSet, io};

use capsid_core::testing::Result as Tested;
use capsid_model::{CallId, cluster::Role};
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
};

use super::*;

fn log(text: &str) -> Tested<RetainedLog> {
    let mut log = RetainedLog::default();
    log.append(0, text.as_bytes())?;
    Ok(log)
}

#[test]
fn test_lines_are_taken_whole_and_the_rest_when_the_program_ended() -> Tested {
    let mut output = log("one\ntwo\nthr")?;
    let taken = take(&output, 0, false);
    assert_eq!((taken.text.as_slice(), taken.next), (&b"one\ntwo\n"[..], 8));
    assert_eq!(take(&output, 8, false).next, 8);
    assert_eq!(take(&output, 8, true).text, b"thr");

    // Output that was overwritten is counted.
    output.start = 4;
    output.bytes.drain(..4);
    let taken = take(&output, 2, false);
    assert_eq!((taken.lost, taken.text.as_slice()), (2, &b"two\n"[..]));
    assert_eq!(take(&output, output.end, true).text, [] as [u8; 0]);
    Ok(())
}

fn record() -> Tested<WorkerRecord> {
    Ok(WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: capsid_host::boot_id()?,
        supervisor: None,
        observed: ObservedState::Removed,
        cleanup: CleanupState::Pending,
    })
}

fn source(owner: &str) -> Source {
    Source {
        sink: ProjectId::DEFAULT,
        project: "acme/shop".into(),
        owner: owner.into(),
        instance: "embed-1".into(),
    }
}

#[test]
fn test_records_name_their_project_owner_and_call() -> Tested {
    let call = CallId::new();
    let record = record()?;
    let text = format!("[{call}] hi\nplain\n");
    let records = |owner: &str| -> Tested<(Value, Value)> {
        let mut batch = otlp::Batch::new(UnixMillis::from_secs(5));
        let taken = take(&log(&text)?, 0, false);
        batch.add(record.attempt, &record, &source(owner), &taken);
        let mut sent: Value = serde_json::from_slice(&batch.encode())?;
        let sent = sent["resourceLogs"][0].take();
        Ok((
            sent["resource"]["attributes"].clone(),
            sent["scopeLogs"][0]["logRecords"].clone(),
        ))
    };
    let (resource, lines) = records("function/embed")?;
    assert!(resource.to_string().contains("acme/shop"));
    assert_eq!(lines[0]["body"]["stringValue"], "hi");
    assert_eq!(lines[0]["attributes"][0]["key"], "capsid.call");
    assert_eq!(
        lines[0]["attributes"][0]["value"]["stringValue"],
        call.to_string()
    );
    assert_eq!(lines[1]["body"]["stringValue"], "plain");
    assert_eq!(lines[1]["timeUnixNano"], "5000000000");
    let (_, lines) = records("service/web")?;
    assert_eq!(lines[0]["body"]["stringValue"], format!("[{call}] hi"));
    Ok(())
}

// Answers one request with a status, and returns what it got.
async fn serve(listener: TcpListener, status: &str) -> io::Result<String> {
    let (mut stream, _) = listener.accept().await?;
    let mut request = Vec::new();
    while !request.ends_with(b"{}") {
        let mut buffer = [0; 1024];
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            break;
        }

        request.extend_from_slice(&buffer[..count]);
    }
    let answer =
        format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nlocation: http://127.0.0.1:1/\r\n\r\n");
    stream.write_all(answer.as_bytes()).await?;
    Ok(String::from_utf8_lossy(&request).into_owned())
}

#[tokio::test]
async fn test_a_sink_is_reached_only_where_the_policy_allows() -> Tested {
    let mut policy = Policy::default();
    let mut sent = Vec::new();
    for (allow, status) in [
        (false, "200 OK"),
        (true, "200 OK"),
        (true, "503 Busy"),
        (true, "400 No"),
        (true, "307 Elsewhere"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        policy.destinations = if allow {
            [address.to_string()].into()
        } else {
            BTreeSet::from(["public".to_owned()])
        };
        let access = SinkAccess {
            url: format!("http://{address}/v1/logs"),
            headers: [("x-api-key".to_owned(), "word".to_owned())].into(),
            policy: policy.clone(),
        };
        let server = tokio::spawn(serve(listener, status));
        let result = post(&access, b"{}".to_vec()).await;
        if allow {
            let request = server.await??;
            assert!(request.starts_with("POST /v1/logs"), "{request}");
            assert!(request.contains("x-api-key: word"), "{request}");
        } else {
            server.abort();
        }
        sent.push(result.map_err(|error| error.is_busy()));
    }
    assert_eq!(sent, [Err(true), Ok(()), Err(true), Err(false), Err(false)]);
    Ok(())
}

#[tokio::test]
async fn test_a_post_that_panicked_keeps_its_lines_and_frees_its_sink() -> Tested {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path());
    let link = MemberLink::new(root.clone(), Role::Worker);
    let mut exporter = Exporter::new(root, link, watch::channel(None).1);
    let record = record()?;
    let attempt = record.attempt;
    exporter.followed.insert(
        attempt,
        Followed {
            record,
            source: source("function/embed"),
            offset: 3,
            sending: true,
        },
    );
    let post = exporter
        .posts
        .spawn(async { panic!("expected by this test") });
    let sending = Sending {
        sink: ProjectId::DEFAULT,
        offsets: vec![(attempt, 8)],
    };
    exporter.sending.insert(post.id(), sending);
    let posted = exporter.posts.join_next_with_id().await;
    exporter.settle(posted.ok_or("nothing was sent")?);
    let followed = &exporter.followed[&attempt];
    assert_eq!((followed.sending, followed.offset), (false, 3));
    assert!(exporter.sending.is_empty());
    Ok(())
}
