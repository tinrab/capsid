use std::{
    fs::{self, DirBuilder, File},
    io::Read,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path as FilePath, PathBuf},
};

use axum::{
    Json,
    extract::{DefaultBodyLimit, Path},
    handler::Handler as _,
    routing::{get, post},
};
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_file::{Node, Root, Snapshot};
use capsid_image::artifact::ArtifactKind;
use capsid_model::{
    access::ObjectKind,
    api::route,
    image::version::PushReceipt,
    script::{
        DeployRequest, HostSettings, HostStatus, Inspection, MAX_SOURCE_BYTES, Module, ModuleKind,
        PullRequest, PushRequest, RollbackRequest, Script, Spec, Version,
    },
};
use capsid_protocol::ContentDigest;
use capsid_store::ScriptSource;
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::scripts as control,
    registry::{open_push, pull_layer},
    scratch,
};

// A deploy carries every module, escaped in JSON, beside its spec.
const MAX_DEPLOY_BYTES: usize = 4 * MAX_SOURCE_BYTES;

// The module tree as a canonical tar: the sources, a header for each file and
// directory, and padding.
const MAX_ARCHIVE_BYTES: usize = 4 * MAX_SOURCE_BYTES;

const MODULE_MODE: u32 = 0o644;

const DIRECTORY_MODE: u32 = 0o755;

async fn deploy(state: ApiState, Json(request): Json<DeployRequest>) -> Result<Json<Version>> {
    state.reply(control::Deploy { request }).await
}

// Pushes a version as a script artifact: its spec as the config and its
// modules as a canonical tar layer.
async fn push(state: ApiState, Json(request): Json<PushRequest>) -> Result<Json<PushReceipt>> {
    let ScriptSource { spec, modules } = state
        .call(control::Source {
            target: request.name,
            version: request.version,
        })
        .await?;
    let mut push = open_push(&state, &request.reference, "script").await?;
    let scratch = scratch::create(&state.root, "script-push")?;
    let directory = scratch.path().to_owned();
    let archive = task::spawn_blocking(move || module_archive(&modules, &directory)).await??;
    let config = serde_json::to_vec(&spec)?;
    let manifest = push
        .session
        .push_artifact(
            ArtifactKind::Script,
            &config,
            &archive.path,
            &archive.digest,
            archive.bytes,
        )
        .await?;
    Ok(Json(PushReceipt {
        reference: request.reference,
        manifest,
    }))
}

// Deploys the version a script artifact holds into the project.
async fn pull(state: ApiState, Json(request): Json<PullRequest>) -> Result<Json<Version>> {
    let pulled = pull_layer(
        &state,
        request.reference,
        ArtifactKind::Script,
        len_u64(MAX_ARCHIVE_BYTES),
    )
    .await?;
    let spec: Spec = serde_json::from_slice(&pulled.config)?;
    let (layer, expected) = (pulled.path.clone(), pulled.digest.clone());
    let directory = pulled.scratch.path().to_owned();
    let modules =
        task::spawn_blocking(move || read_modules(&layer, &expected, &directory)).await??;
    state
        .reply(control::Deploy {
            request: DeployRequest {
                request_id: request.request_id,
                spec,
                modules,
            },
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Script>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn rollback(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Script>> {
    state.reply(control::Rollback { target, request }).await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Script>> {
    state.reply(control::Remove { target }).await
}

async fn host(state: ApiState) -> Result<Json<HostStatus>> {
    state.reply(control::Host).await
}

async fn set_host(state: ApiState, Json(settings): Json<HostSettings>) -> Result<Json<HostStatus>> {
    state.reply(control::SetHost { settings }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::SCRIPTS,
            collection(ObjectKind::Script),
            get(list).post(deploy.layer(DefaultBodyLimit::max(MAX_DEPLOY_BYTES))),
        )
        .route(
            route::SCRIPT_PUSHES,
            collection(ObjectKind::Script),
            post(push),
        )
        .route(
            route::SCRIPT_PULLS,
            collection(ObjectKind::Script),
            post(pull),
        )
        .route(
            route::SCRIPT_HOST,
            collection(ObjectKind::Script),
            get(host).post(set_host),
        )
        .route(route::SCRIPT, record(ObjectKind::Script), get(inspect))
        .route(
            route::SCRIPT_ROLLBACK,
            record(ObjectKind::Script),
            post(rollback),
        )
        .route(
            route::SCRIPT_REMOVE,
            record(ObjectKind::Script),
            post(remove),
        )
}

struct ModuleArchive {
    path: PathBuf,

    digest: ContentDigest,

    bytes: u64,
}

// Writes the modules as files under `scratch` with fixed modes, and the
// canonical tar of that tree beside them.
fn module_archive(modules: &[Module], scratch: &FilePath) -> Result<ModuleArchive> {
    let tree = scratch.join("modules");
    let mut directories = DirBuilder::new();
    directories.mode(DIRECTORY_MODE);
    directories.create(&tree)?;
    fs::set_permissions(&tree, fs::Permissions::from_mode(DIRECTORY_MODE))?;
    for module in modules {
        let path = tree.join(&module.name);
        let mut parent = tree.clone();
        for component in FilePath::new(&module.name)
            .parent()
            .into_iter()
            .flat_map(FilePath::components)
        {
            parent.push(component);
            if !parent.is_dir() {
                directories.create(&parent)?;
                fs::set_permissions(&parent, fs::Permissions::from_mode(DIRECTORY_MODE))?;
            }
        }

        fs::write(&path, &module.source)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(MODULE_MODE))?;
    }

    let snapshot = Snapshot::capture(&Root::open(&tree)?, b"/.", scratch)?;
    let path = scratch.join("layer.tar");
    snapshot.write_archive(&mut File::create(&path)?)?;
    Ok(ModuleArchive {
        digest: ContentDigest::read(File::open(&path)?)?,
        bytes: fs::metadata(&path)?.len(),
        path,
    })
}

// Reads a script artifact's layer back into modules; it must be the canonical
// tar of files with module names.
fn read_modules(
    layer: &FilePath,
    expected: &ContentDigest,
    scratch: &FilePath,
) -> Result<Vec<Module>> {
    let (snapshot, digest) = Snapshot::read_archive(&mut File::open(layer)?, scratch)?;
    if digest != *expected {
        return Err(Error::invalid("the script layer differs from its digest"));
    }

    let mut modules = Vec::new();
    for (index, entry) in snapshot.tree().entries.iter().enumerate() {
        let name = String::from_utf8(entry.path.clone()).map_err(|error| {
            Error::invalid("a script module name is not UTF-8").with_source(error)
        })?;
        match entry.node {
            Node::Directory { .. } => {}
            Node::File { .. } => {
                let kind = ModuleKind::of(&name).ok_or_else(|| {
                    Error::invalid(format!("script module {name:?} has no known extension"))
                })?;
                let mut bytes = Vec::new();
                snapshot.payload(index)?.read_to_end(&mut bytes)?;
                let source = String::from_utf8(bytes).map_err(|error| {
                    Error::invalid(format!("script module {name:?} is not UTF-8"))
                        .with_source(error)
                })?;
                modules.push(Module { name, kind, source });
            }
            Node::Symlink { .. } => {
                return Err(Error::invalid("a script artifact holds no symbolic links"));
            }
        }
    }
    Ok(modules)
}
