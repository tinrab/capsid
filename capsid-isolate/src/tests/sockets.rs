use std::{sync::Arc, time::Duration};

use capsid_core::{sync::lock, testing::Result};
use capsid_model::{
    DurableClassId,
    durable::{CLASS_HEADER, KEY_HEADER},
};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::{
    net::{TcpListener, TcpStream},
    time,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        ClientRequestBuilder, Message,
        http::Uri,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

use crate::{
    invocation::{Answer, ObjectEvent, ObjectName},
    server,
    sockets::{Accepted, MAX_MESSAGE_BYTES, Outgoing, Sockets},
    tests::durables::{Host, get, host, key},
};

type Client = WebSocketStream<TcpStream>;

const ROOM: &str = r#"
    let constructed = 0;
    export class Room {
        constructor(ctx) {
            this.ctx = ctx;
            constructed++;
        }

        async fetch(request) {
            const name = new URL(request.url).searchParams.get("name");
            const { socket, response } = this.ctx.sockets.accept(request, {
                tags: [name, "all"],
                attachment: { name },
            });
            socket.send(`welcome ${name}`);
            return response;
        }

        socketMessage(socket, data) {
            const { name } = socket.attachment;
            if (data instanceof ArrayBuffer) {
                socket.send(new Uint8Array(data).reverse());
            } else if (data === "who") {
                const names = this.ctx.sockets.list("all").map((other) => other.attachment.name);
                socket.send(names.sort().join(","));
            } else if (data === "bye") {
                socket.close(4000, "bye");
            } else if (data.startsWith("close ")) {
                try {
                    socket.close(Number(data.slice("close ".length)));
                } catch (error) {
                    socket.send(error.message);
                }
            } else if (data === "write") {
                this.ctx.storage.put("written", true);
                socket.send("written");
            } else {
                for (const other of this.ctx.sockets.list("all")) {
                    other.send(`${name}@${constructed}: ${data}`);
                }
            }
        }

        socketClose(socket, code, reason, wasClean) {
            this.ctx.storage.put("closed", [socket.attachment?.name ?? null, code, reason, wasClean]);
            for (const other of this.ctx.sockets.list()) other.send(`left ${code}`);
        }

        closed() {
            return this.ctx.storage.get("closed") ?? null;
        }
    }
"#;

// Serves the host's control port, as the guest agent forwards it.
async fn serve(host: &Host) -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    tokio::spawn(server::serve(listener, Arc::clone(&host.catalog)));
    Ok(port)
}

async fn connect(host: &Host, port: u16, key: &str, name: &str) -> Result<Client> {
    let uri: Uri = format!("ws://127.0.0.1:{port}/?name={name}").parse()?;
    let request = ClientRequestBuilder::new(uri)
        .with_header(CLASS_HEADER, host.id.to_string())
        .with_header(KEY_HEADER, key);
    let stream = TcpStream::connect(("127.0.0.1", port)).await?;
    let (client, response) = client_async(request, stream).await?;
    assert_eq!(response.status(), 101);
    assert!(response.headers().get("x-capsid-socket").is_none());
    Ok(client)
}

async fn next(client: &mut Client) -> Result<Message> {
    let read = time::timeout(Duration::from_secs(10), client.next())
        .await?
        .ok_or("the socket ended")?;
    Ok(read?)
}

async fn text(client: &mut Client) -> Result<String> {
    match next(client).await? {
        Message::Text(text) => Ok(text.as_str().to_owned()),
        other => Err(format!("not text: {other:?}").into()),
    }
}

async fn closed(client: &mut Client) -> Result<(u16, String)> {
    loop {
        match next(client).await? {
            Message::Close(Some(frame)) => {
                return Ok((u16::from(frame.code), frame.reason.as_str().to_owned()));
            }
            Message::Close(None) => return Ok((1005, String::new())),
            _ => {}
        }
    }
}

#[tokio::test]
async fn test_a_room_of_sockets_sleeps_and_wakes_with_its_attachments() -> Result {
    let host = host(ROOM)?;
    let port = serve(&host).await?;
    let room = key("room", true)?;
    let mut ana = connect(&host, port, &room, "ana").await?;
    let mut bob = connect(&host, port, &room, "bob").await?;
    assert_eq!(text(&mut ana).await?, "welcome ana");
    assert_eq!(text(&mut bob).await?, "welcome bob");

    ana.send(Message::text("hi")).await?;
    assert_eq!(text(&mut ana).await?, "ana@1: hi");
    assert_eq!(text(&mut bob).await?, "ana@1: hi");
    bob.send(Message::text("who")).await?;
    assert_eq!(text(&mut bob).await?, "ana,bob");

    // Evicted, the object keeps its sockets; the next message wakes a new
    // instance, which reads the sender's attachment.
    time::sleep(Duration::from_millis(700)).await;
    ana.send(Message::text("again")).await?;
    assert_eq!(text(&mut ana).await?, "ana@2: again");
    assert_eq!(text(&mut bob).await?, "ana@2: again");

    ana.send(Message::binary(vec![1, 2, 3])).await?;
    assert_eq!(next(&mut ana).await?, Message::binary(vec![3, 2, 1]));

    // A client that leaves is a close event, with its attachment.
    bob.send(Message::Close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "done".into(),
    })))
    .await?;
    assert_eq!(text(&mut ana).await?, "left 1000");
    let gone = host.call(&room, "closed", serde_json::json!([])).await?;
    assert_eq!(gone, serde_json::json!(["bob", 1000, "done", true]));

    // The object closes a socket itself.
    ana.send(Message::text("bye")).await?;
    assert_eq!(closed(&mut ana).await?, (4000, "bye".to_owned()));
    Ok(())
}

#[tokio::test]
async fn test_a_socket_message_waits_for_the_commit_before_it() -> Result {
    let host = host(ROOM)?;
    let port = serve(&host).await?;
    let room = key("room", true)?;
    let mut ana = connect(&host, port, &room, "ana").await?;
    assert_eq!(text(&mut ana).await?, "welcome ana");

    host.memory.hold(true);
    ana.send(Message::text("write")).await?;
    assert!(
        time::timeout(Duration::from_millis(300), ana.next())
            .await
            .is_err(),
        "the message left before its commit was durable"
    );
    host.memory.hold(false);
    assert_eq!(text(&mut ana).await?, "written");
    Ok(())
}

#[tokio::test]
async fn test_a_stopping_host_and_a_deletion_close_their_sockets() -> Result {
    let host = host(ROOM)?;
    let port = serve(&host).await?;
    let room = key("room", true)?;
    let mut ana = connect(&host, port, &room, "ana").await?;
    assert_eq!(text(&mut ana).await?, "welcome ana");
    host.event(&room, ObjectEvent::Delete).await?;
    assert_eq!(
        closed(&mut ana).await?,
        (1000, "the durable was deleted".to_owned())
    );

    let mut bob = connect(&host, port, &room, "bob").await?;
    assert_eq!(text(&mut bob).await?, "welcome bob");
    host.catalog.stop();
    assert_eq!(
        closed(&mut bob).await?,
        (1012, "the script host is stopping".to_owned())
    );
    assert_eq!(host.catalog.sockets.count(), 0);
    Ok(())
}

#[tokio::test]
async fn test_a_close_code_out_of_range_throws() -> Result {
    let host = host(ROOM)?;
    let port = serve(&host).await?;
    let room = key("room", true)?;
    let mut ana = connect(&host, port, &room, "ana").await?;
    assert_eq!(text(&mut ana).await?, "welcome ana");
    for code in ["1001", "70000"] {
        ana.send(Message::text(format!("close {code}"))).await?;
        assert_eq!(
            text(&mut ana).await?,
            "a close code is 1000 or from 3000 to 4999",
            "code {code}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_a_request_without_an_upgrade_is_not_a_socket() -> Result {
    let host = host(ROOM)?;
    let room = key("room", true)?;
    let answer = host.send(&room, get("/?name=x")).await?;
    assert!(
        !matches!(answer, Answer::Response(ref response) if response.status == 101),
        "a plain request was accepted as a socket"
    );
    Ok(())
}

#[tokio::test]
async fn test_a_client_that_does_not_read_loses_its_socket_at_the_byte_limit() -> Result {
    let sockets = Sockets::default();
    let class = DurableClassId::new();
    let name = ObjectName {
        class: "rooms".to_owned(),
        key: "room".to_owned(),
    };
    let accepted = Accepted {
        tags: Vec::new(),
        attachment: None,
    };
    let id = sockets.accept(class, &name, 0, 1, accepted)?;
    let mut attached = sockets.attach(id, class, "room").ok_or("no socket")?;
    let message = || Outgoing::Binary(vec![0; MAX_MESSAGE_BYTES]);
    for _ in 0..8 {
        sockets.send(id, message());
    }
    assert!(sockets.owns(&name, id));

    // Reading one message makes room for one more.
    drop(attached.outgoing.recv().await);
    sockets.send(id, message());
    assert!(sockets.owns(&name, id));
    sockets.send(id, message());
    assert!(!sockets.owns(&name, id));
    assert_eq!(
        lock(&attached.closing).as_ref().map(|(code, _)| *code),
        Some(1008)
    );
    Ok(())
}
