use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    str,
    sync::Arc,
};

use cell_p2p::{Error, GossipMessage, Incoming, LocalServer, Result, Runtime, Validator};
use cell_protocol::ContentDigest;
use tokio::{io::AsyncWriteExt, task::JoinSet};
use tokio_util::sync::CancellationToken;

pub(crate) const ECHO_PROTOCOL: &str = "echo-v1";

pub(crate) const OBJECTS_PROTOCOL: &str = "objects-v1";

const OBJECT_RESPONSE: &[u8] = b"cell-object-v1\0";

const MAX_OBJECTS: usize = 16;

const MAX_OBJECT_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy)]
#[repr(u8)]
enum ObjectStatus {
    Found = 0,

    Missing = 1,

    InvalidDigest = 2,
}

#[derive(Default)]
pub(crate) struct Objects(BTreeMap<ContentDigest, Vec<u8>>);

impl Objects {
    pub(crate) async fn load(paths: &[PathBuf], frame_bytes: usize) -> io::Result<Self> {
        if paths.len() > MAX_OBJECTS {
            return Err(cell::error::Error::invalid("object store limit exceeded").into());
        }

        let maximum = frame_bytes
            .min(MAX_OBJECT_BYTES)
            .saturating_sub(OBJECT_RESPONSE.len() + 1);
        let mut objects = BTreeMap::new();
        for path in paths {
            let bytes = super::read(path, maximum).await?;
            objects.insert(ContentDigest::of(&bytes), bytes);
        }
        Ok(Self(objects))
    }

    fn reply(&self, request: &[u8]) -> Vec<u8> {
        let Some(digest) = parse_digest(request) else {
            return object_reply(ObjectStatus::InvalidDigest, &[]);
        };
        match self.0.get(&digest) {
            Some(object) => object_reply(ObjectStatus::Found, object),
            None => object_reply(ObjectStatus::Missing, &[]),
        }
    }
}

pub(crate) struct Demo {
    pub(crate) echo: bool,

    pub(crate) objects: Objects,
}

fn parse_digest(bytes: &[u8]) -> Option<ContentDigest> {
    ContentDigest::from_hex(str::from_utf8(bytes).ok()?).ok()
}

pub(crate) fn announcement_validator() -> Validator {
    Arc::new(|message: GossipMessage| {
        Box::pin(async move { parse_digest(&message.data).is_some() })
    })
}

fn object_reply(status: ObjectStatus, bytes: &[u8]) -> Vec<u8> {
    let mut response = Vec::with_capacity(OBJECT_RESPONSE.len() + 1 + bytes.len());
    response.extend_from_slice(OBJECT_RESPONSE);
    response.push(status as u8);
    response.extend_from_slice(bytes);
    response
}

pub(crate) fn object_payload(response: &[u8]) -> io::Result<&[u8]> {
    let invalid = |reason: &'static str| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            cell::error::Error::invalid(reason),
        )
    };
    let Some((status, payload)) = response
        .strip_prefix(OBJECT_RESPONSE)
        .and_then(|bytes| bytes.split_first())
    else {
        return Err(invalid("invalid object response"));
    };
    match *status {
        0 => Ok(payload),
        1 => Err(cell::error::Error::not_found("object not found").into()),
        2 => Err(invalid("invalid object digest")),
        _ => Err(invalid("invalid object response")),
    }
}

pub(crate) async fn serve(
    mut runtime: Runtime,
    directory: &Path,
    demo: Demo,
    cancellation: CancellationToken,
) -> Result<()> {
    let handle = runtime.handle();
    let mut incoming = runtime.take_incoming()?;
    let server = LocalServer::bind(handle.clone(), directory)?;
    let api_cancelled = cancellation.child_token();
    let mut api = JoinSet::new();
    api.spawn(server.run(api_cancelled.clone()));
    let demo = Arc::new(demo);
    let mut handlers = JoinSet::new();
    let maximum = handle.status().limits.streams;
    let result = loop {
        let step = tokio::select! {
            () = cancellation.cancelled() => break Ok(()),
            Some(result) = api.join_next() => break result?,
            incoming = incoming.recv() => match incoming {
                Some(incoming) => admit(&mut handlers, maximum, incoming, &demo),
                None => break Err(Error::Closed),
            },
            Some(result) = handlers.join_next(), if !handlers.is_empty() => {
                result.map(drop).map_err(Error::from)
            }
        };
        if let Err(error) = step {
            break Err(error);
        }
    };
    api_cancelled.cancel();
    handlers.abort_all();
    while handlers.join_next().await.is_some() {}
    let mut api_result = Ok(());
    while let Some(result) = api.join_next().await {
        if let Err(error) = result.map_err(Error::from).and_then(|result| result) {
            api_result = Err(error);
        }
    }

    let stopped = runtime.shutdown().await;
    result.and(api_result).and(stopped)
}

// Handler failures stay with their stream; a panicked handler stops the
// server. Completed handlers are reaped before testing capacity.
fn admit(
    handlers: &mut JoinSet<Result<()>>,
    maximum: usize,
    incoming: Incoming,
    demo: &Arc<Demo>,
) -> Result<()> {
    while let Some(result) = handlers.try_join_next() {
        let _ = result?;
    }

    if handlers.len() < maximum {
        handlers.spawn(respond(incoming, Arc::clone(demo)));
    }
    Ok(())
}

async fn respond(mut incoming: Incoming, demo: Arc<Demo>) -> Result<()> {
    if incoming.management {
        return Err(Error::Unauthorized);
    }

    let request = incoming.stream.read_frame().await?;
    let response = match incoming.protocol.as_str() {
        ECHO_PROTOCOL if demo.echo => request,
        OBJECTS_PROTOCOL => demo.objects.reply(&request),
        _ => return Err(Error::Unauthorized),
    };
    incoming.stream.write_frame(&response).await?;
    incoming.stream.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests;
