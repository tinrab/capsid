// The connection of a socket an object accepted: messages from the client
// become events of the object, and what the object's output gate releases
// goes to the client.

use std::{sync::Arc, time::Duration};

use capsid_core::ErrorReport as _;
use capsid_protocol::DurableClassId;
use futures_util::{SinkExt as _, StreamExt as _};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::{sync::watch, time};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message as Frame,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

use crate::{
    catalog::Catalog,
    invocation::{Message, SocketEvent},
    sockets::{Attached, CLOSE_NORMAL, Closing, MAX_MESSAGE_BYTES, Outgoing, Waiting},
};

// The code a close event reports when the client closed without one, and
// when the connection broke (RFC 6455, section 7.1.5).
const NO_STATUS: u16 = 1005;

const ABNORMAL: u16 = 1006;

// How long the writer may take to send what is queued after the client
// left.
const WRITER_GRACE: Duration = Duration::from_secs(5);

// How long a client may take to read what is queued, and to answer, after
// the host closed its socket.
const CLOSE_GRACE: Duration = Duration::from_secs(30);

fn close_frame(code: u16, reason: String) -> Frame {
    Frame::Close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: reason.into(),
    }))
}

// Ends once a client that the host closed has had its time to answer.
async fn given_up(mut closing: watch::Receiver<Closing>) {
    let _ = closing.wait_for(Option::is_some).await;
    time::sleep(CLOSE_GRACE).await;
}

// Serves socket `id` of the object `key` of `class` once the client's
// upgrade finishes.
pub(crate) async fn serve(
    catalog: Arc<Catalog>,
    class: DurableClassId,
    key: String,
    id: u64,
    upgrade: OnUpgrade,
    attached: Attached,
) {
    let Ok(upgraded) = upgrade.await else {
        catalog.sockets.left(id);
        return;
    };
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_MESSAGE_BYTES));
    let stream =
        WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(config)).await;
    let (mut sink, mut source) = stream.split();
    let Attached {
        mut outgoing,
        closing,
    } = attached;
    let closed = closing.clone();
    let mut writer = tokio::spawn(async move {
        while let Some(Waiting { outgoing, room }) = outgoing.recv().await {
            let (frame, last) = match outgoing {
                Outgoing::Text(text) => (Frame::text(text), false),
                Outgoing::Binary(data) => (Frame::binary(data), false),
                Outgoing::Close { code, reason } => (close_frame(code, reason), true),
            };
            if sink.send(frame).await.is_err() || last {
                return;
            }

            drop(room);
        }

        // The host closed the socket, and sends why last.
        let (code, reason) = closed
            .borrow()
            .clone()
            .unwrap_or((CLOSE_NORMAL, String::new()));
        let _ = sink.send(close_frame(code, reason)).await;
    });

    let given_up = given_up(closing.clone());
    tokio::pin!(given_up);

    // One message at a time: the next is read once the object took the last,
    // so a client that sends faster than its object handles waits.
    let ended = loop {
        let read = tokio::select! {
            read = source.next() => read,
            () = &mut given_up => None,
        };
        let Some(read) = read else {
            break SocketEvent::Close {
                code: ABNORMAL,
                reason: String::new(),
                clean: false,
            };
        };
        let message = match read {
            Ok(Frame::Text(text)) => Message::Text(text.as_str().to_owned()),
            Ok(Frame::Binary(data)) => Message::Binary(data.to_vec()),
            Ok(Frame::Close(frame)) => {
                let (code, reason) = frame.map_or((NO_STATUS, String::new()), |frame| {
                    (u16::from(frame.code), frame.reason.as_str().to_owned())
                });
                break SocketEvent::Close {
                    code,
                    reason,
                    clean: true,
                };
            }
            Ok(Frame::Ping(_) | Frame::Pong(_) | Frame::Frame(_)) => continue,
            Err(error) => break SocketEvent::Error(error.report().to_string()),
        };
        catalog
            .socket_event(class, &key, id, None, SocketEvent::Message(message))
            .await;
    };

    // The object doesn't hear of a socket that it closed itself, but does of
    // one that the host closed because its client was too slow.
    let closed_here = closing.borrow().clone();
    let ended = match closed_here {
        Some((code, reason)) => SocketEvent::Close {
            code,
            reason,
            clean: matches!(ended, SocketEvent::Close { clean: true, .. }),
        },
        None => ended,
    };
    if let Some(closed) = catalog.sockets.left(id) {
        catalog
            .socket_event(class, &key, id, Some(closed), ended)
            .await;
    }

    if time::timeout(WRITER_GRACE, &mut writer).await.is_err() {
        writer.abort();
    }
}
