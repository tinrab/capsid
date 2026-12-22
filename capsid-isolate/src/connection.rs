// The connection of a socket an object accepted: messages from the client
// become events of the object, and what the object's output gate releases
// goes to the client.

use std::{sync::Arc, time::Duration};

use capsid_core::{ErrorReport as _, sync::lock};
use capsid_protocol::DurableClassId;
use futures_util::{SinkExt as _, StreamExt as _};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::time;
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
    sockets::{Attached, CLOSE_NORMAL, MAX_MESSAGE_BYTES, Outgoing, Waiting},
};

// The code a close event reports when the client closed without one, and
// when the connection broke (RFC 6455, section 7.1.5).
const NO_STATUS: u16 = 1005;

const ABNORMAL: u16 = 1006;

// How long the writer may take to send what is queued after the client
// left.
const WRITER_GRACE: Duration = Duration::from_secs(5);

fn close_frame(code: u16, reason: String) -> Frame {
    Frame::Close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: reason.into(),
    }))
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
        let (code, reason) = lock(&closing)
            .clone()
            .unwrap_or((CLOSE_NORMAL, String::new()));
        let _ = sink.send(close_frame(code, reason)).await;
    });

    // One message at a time: the next is read once the object took the last,
    // so a client that sends faster than its object handles waits. Once the
    // host closed the socket, the client has a moment to answer.
    let mut written = false;
    let ended = loop {
        let read = if written {
            time::timeout(WRITER_GRACE, source.next())
                .await
                .ok()
                .flatten()
        } else {
            tokio::select! {
                read = source.next() => read,
                _ = &mut writer => {
                    written = true;
                    continue;
                }
            }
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

    // Unless the host closed it first, the object learns that it closed.
    if let Some(closed) = catalog.sockets.left(id) {
        catalog
            .socket_event(class, &key, id, Some(closed), ended)
            .await;
    }

    if !written && time::timeout(WRITER_GRACE, &mut writer).await.is_err() {
        writer.abort();
    }
}
