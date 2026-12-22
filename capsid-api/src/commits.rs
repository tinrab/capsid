use std::{path::Path, sync::Arc, time::Duration};

use axum::{Json, extract::Path as Target, routing::post};
use capsid_attachment::Operation;
use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::{read_frame, write_frame};
use capsid_image::Process;
use capsid_model::{
    RequestId,
    access::ObjectKind,
    api::{CommitRequest, route},
    image::{ImportRequest, Preparation},
};
use capsid_protocol::{ContentDigest, Hasher, copy};
use tokio::{
    fs,
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    task,
};

use crate::{
    ApiState,
    access::{Routes, record},
    control::commits::{Base, Source},
    conversion::to_usize,
    layers, scratch,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

const LAYER_BUFFER_BYTES: usize = bytes_usize(256 * KIB);

// Reads the sandbox's changes as a layer while its guest keeps it paused,
// adds the layer to the base image's source archive, and imports the result,
// which the builder then prepares like any other image.
async fn commit(
    state: ApiState,
    Target(target): Target<String>,
    Json(request): Json<CommitRequest>,
) -> Result<Json<Preparation>> {
    let permit = state.session(&state.uploads, "commit")?;
    let caller = state.caller()?.clone();
    let base = state
        .call_worker(|| Source {
            caller: caller.clone(),
            target: target.clone(),
        })
        .await?;
    let scratch = scratch::create(&state.root, "commit")?;
    let (digest, bytes) = capsid_host::with_deadline(
        copy::LAYER_DEADLINE,
        "sandbox layer transfer",
        read_layer(
            &state,
            &base,
            request.request_id,
            &layers::layer_path(scratch.path()),
        ),
    )
    .await??;

    let runtime = request.runtime.unwrap_or(base.runtime);
    let root = Arc::clone(&state.root);
    let directory = scratch.path().to_owned();
    let base_process = request.base_process;
    let object = task::spawn_blocking(move || {
        let process = Process {
            argv: &base.argv,
            working_directory: &base.process.working_directory,
            user: &base.process.user,
            stop_signal: base.process.stop_signal.to_string(),
        };
        let extended = layers::Base {
            archive: &base.archive,
            reference: base.reference.as_deref(),
            manifest: &base.manifest,
        };
        layers::compose(
            &root,
            &directory,
            &extended,
            &digest,
            bytes,
            (!base_process).then_some(&process),
        )
    })
    .await??;

    let request = ImportRequest {
        request_id: request.request_id,
        archive: object.digest.clone(),
        name: request.name,
        reference: None,
        manifest: None,
        runtime,
    };
    layers::import(&state, scratch.path(), object, permit, request).await
}

async fn read_layer(
    state: &ApiState,
    base: &Base,
    request_id: RequestId,
    path: &Path,
) -> Result<(ContentDigest, u64)> {
    let operation = Operation::Copy {
        request_id,
        action: copy::Action::Layer,
    };
    let mut channel = state
        .cluster
        .attachments
        .open(base.target.clone(), operation)
        .await?;
    let response: copy::Response = capsid_host::with_deadline(
        HANDSHAKE_TIMEOUT,
        "sandbox layer handshake",
        channel.read_frame(),
    )
    .await??;
    match response {
        copy::Response::Ready => receive(&mut channel, request_id, path).await,
        response => Err(refused(response)),
    }
}

fn refused(response: copy::Response) -> Error {
    match response {
        copy::Response::Rejected { message } | copy::Response::Uncertain { message } => {
            Error::conflict(message)
        }
        copy::Response::Ready | copy::Response::Complete { .. } => {
            Error::internal("the guest answered a layer request out of order")
        }
    }
}

// Writes the layer the guest measured to `path`, checks it against that
// measure, and acknowledges the guest's receipt, which resumes the sandbox.
async fn receive(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    request_id: RequestId,
    path: &Path,
) -> Result<(ContentDigest, u64)> {
    let (bytes, digest) = match read_frame::<copy::Measured>(stream).await? {
        copy::Measured::Ready { bytes, digest } => (bytes, digest),
        copy::Measured::Rejected { message } => return Err(Error::conflict(message)),
    };
    if bytes > copy::MAX_LAYER_BYTES {
        return Err(Error::invalid(
            "the sandbox's layer exceeds the largest commit",
        ));
    }

    let mut file = fs::File::create(path).await?;
    let mut hasher = Hasher::default();
    let mut buffer = vec![0; LAYER_BUFFER_BYTES];
    let mut remaining = bytes;
    while remaining > 0 {
        let wanted = to_usize(remaining.min(len_u64(buffer.len())), "layer read")?;
        let count = stream.read(&mut buffer[..wanted]).await?;
        if count == 0 {
            return Err(Error::internal("the sandbox's layer ended early"));
        }

        hasher.update(&buffer[..count]);
        file.write_all(&buffer[..count]).await?;
        remaining -= len_u64(count);
    }

    file.sync_all().await?;
    if hasher.digest() != digest {
        return Err(Error::internal(
            "the sandbox's layer differs from its measure",
        ));
    }

    match read_frame::<copy::Response>(stream).await? {
        copy::Response::Complete { receipt }
            if receipt.request_id == request_id && receipt.identity == digest =>
        {
            write_frame(stream, &copy::Ack { request_id }).await?;
            stream.shutdown().await?;
            Ok((digest, bytes))
        }
        response => Err(refused(response)),
    }
}

// A commit reads the sandbox's files; its handler also checks that the
// caller may write images.
pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::INSTANCE_COMMIT,
        record(ObjectKind::Instance).exec().on_leader(),
        post(commit),
    )
}
