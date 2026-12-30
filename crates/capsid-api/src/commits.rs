use std::{sync::Arc, time::Duration};

use axum::{Json, extract::Path as Target, routing::post};
use capsid_artifact::ImageBlobs;
use capsid_attachment::Operation;
use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::{read_frame, write_frame};
use capsid_image::{Addition, Process};
use capsid_model::{
    RequestId, Validate as _,
    access::ObjectKind,
    api::{CommitRequest, route},
    image::{
        Image, ObjectSpec,
        request::ImageOperation,
        steps::{CommitStepRequest, StepImage},
    },
};
use capsid_preparation::{
    Staging,
    requests::{Commit, Started, Stored},
};
use capsid_protocol::{Hasher, copy};
use tokio::{
    fs,
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    task,
};
use tokio_util::sync::CancellationToken;

use crate::{
    ApiState,
    access::{Routes, record},
    control::{
        commits::{Base, Source},
        images::{AddStep, StartCommit},
    },
    conversion::to_usize,
    layers,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

const LAYER_BUFFER_BYTES: usize = bytes_usize(256 * KIB);

// What the history of an image says about the layer of a commit.
const CREATED_BY: &str = "capsid commit";

// How much of a step's script the history of its image keeps.
const MAX_HISTORY_CHARS: usize = 1024;

async fn commit(
    state: ApiState,
    Target(target): Target<String>,
    Json(request): Json<CommitRequest>,
) -> Result<Json<ImageOperation>> {
    let CommitRequest {
        request_id,
        name,
        base_process,
    } = request;
    let permit = state.session(&state.uploads, "commit")?;
    let base = source(&state, &target).await?;
    let commit = Commit {
        instance: base.target.instance,
        base_process,
    };
    let start = StartCommit {
        request_id,
        name,
        commit,
    };
    let Started { operation, image } = state.call(start).await?;
    if let Some(image) = image {
        // The client asks for the request, and may leave.
        task::spawn(async move {
            let _permit = permit;
            let origin = base.origin.clone();
            let created_by = CREATED_BY.to_owned();
            let made = add_layer(&state, base, request_id, created_by, base_process).await;
            let _ = image.send(made.map(|image| Stored { image, origin }));
        });
    }
    Ok(Json(operation))
}

async fn commit_step(
    state: ApiState,
    Target(target): Target<String>,
    Json(request): Json<CommitStepRequest>,
) -> Result<Json<StepImage>> {
    request.validate()?;
    let _permit = state.session(&state.uploads, "commit")?;
    let CommitStepRequest { step, script } = request;
    let base = source(&state, &target).await?;
    let ran = script.trim();
    let mut created_by: String = ran.chars().take(MAX_HISTORY_CHARS).collect();
    if created_by.len() < ran.len() {
        created_by.push('…');
    }

    let image = add_layer(&state, base, RequestId::new(), created_by, true).await?;
    state.reply(AddStep { step, image }).await
}

async fn source(state: &ApiState, target: &str) -> Result<Base> {
    let caller = state.caller()?.clone();
    state
        .call_worker(|| Source {
            caller: caller.clone(),
            target: target.to_owned(),
        })
        .await
}

// Reads the sandbox's changes as a layer while its guest keeps it paused, and
// puts the layer on top of the sandbox's image.
async fn add_layer(
    state: &ApiState,
    base: Base,
    request_id: RequestId,
    created_by: String,
    base_process: bool,
) -> Result<Image> {
    let staging = Staging::create(&state.root, CancellationToken::new())?;
    let layer = capsid_host::with_deadline(
        copy::LAYER_TIMEOUT,
        "sandbox layer transfer",
        read_layer(state, &base, request_id, &staging),
    )
    .await??;

    let root = Arc::clone(&state.root);
    task::spawn_blocking(move || {
        let stop_signal = base.process.stop_signal.to_string();
        let process = Process {
            argv: &base.argv,
            working_directory: &base.process.working_directory,
            user: &base.process.user,
            stop_signal: &stop_signal,
        };
        let addition = Addition {
            layer: &layer,
            created_by: &created_by,
            process: (!base_process).then_some(process),
        };
        layers::compose(&root, &staging, &base.image, &addition)
    })
    .await?
}

async fn read_layer(
    state: &ApiState,
    base: &Base,
    request_id: RequestId,
    staging: &Staging,
) -> Result<ObjectSpec> {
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
        copy::Response::Ready => receive(state, &mut channel, request_id, staging).await,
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

// Stores the layer that the guest measured, checks it against that measure, and
// acknowledges the guest's receipt, which resumes the sandbox.
async fn receive(
    state: &ApiState,
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    request_id: RequestId,
    staging: &Staging,
) -> Result<ObjectSpec> {
    let (bytes, digest) = match read_frame::<copy::Measured>(stream).await? {
        copy::Measured::Ready { bytes, digest } => (bytes, digest),
        copy::Measured::Rejected { message } => return Err(Error::conflict(message)),
    };
    if bytes > copy::MAX_LAYER_BYTES {
        return Err(Error::invalid(
            "the sandbox's layer exceeds the largest commit",
        ));
    }

    ImageBlobs::of(&state.root).ensure_room(bytes)?;
    let mut file = fs::File::create(staging.blobs()?.path(&digest)).await?;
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
            Ok(ObjectSpec { digest, bytes })
        }
        response => Err(refused(response)),
    }
}

// A commit reads the sandbox's files; its handler also checks that the
// caller may write images.
pub(crate) fn routes() -> Routes {
    let sandbox = || record(ObjectKind::Instance).exec().on_leader();
    Routes::new()
        .route(route::INSTANCE_COMMIT, sandbox(), post(commit))
        .route(route::INSTANCE_COMMIT_STEP, sandbox(), post(commit_step))
}
