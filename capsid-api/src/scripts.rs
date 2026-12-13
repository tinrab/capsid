use std::{
    fs::{self, DirBuilder, File},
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
use capsid_file::{Durability, Node, Root, Snapshot};
use capsid_image::{artifact::ArtifactKind, selection::check_descriptor};
use capsid_model::{
    access::ObjectKind,
    api::route,
    image::PushReceipt,
    script::{
        DeployRequest, HostSettings, HostStatus, Inspection, MAX_SOURCE_BYTES, Module, ModuleKind,
        PullRequest, PushRequest, RollbackRequest, Script, Spec, Version,
    },
};
use capsid_protocol::ContentDigest;
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::{registry, scripts as control},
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
    if request.reference.digest().is_some() {
        return Err(Error::invalid("push a script to a tag, not a digest"));
    }

    let _permit = state.session(&state.uploads, "script push")?;
    let (spec, modules) = state
        .call(control::Source {
            target: request.name,
            version: request.version,
        })
        .await?;
    let access = state
        .call(registry::Access {
            reference: request.reference.clone(),
        })
        .await?;
    let scratch = scratch::create(&state.root, "script-push")?;
    let directory = scratch.path().to_owned();
    let (layer, digest, size) =
        task::spawn_blocking(move || module_archive(&modules, &directory)).await??;
    let config = serde_json::to_vec(&spec)?;
    let mut session = access
        .client
        .push_session(request.reference.clone(), access.credentials.as_ref())?;
    let manifest = session
        .push_artifact(ArtifactKind::Script, &config, &layer, &digest, size)
        .await?;
    Ok(Json(PushReceipt {
        reference: request.reference,
        manifest,
    }))
}

// Deploys the version a script artifact holds into the project.
async fn pull(state: ApiState, Json(request): Json<PullRequest>) -> Result<Json<Version>> {
    let _permit = state.session(&state.uploads, "script pull")?;
    let access = state
        .call(registry::Access {
            reference: request.reference.clone(),
        })
        .await?;
    let mut session = access
        .client
        .session(request.reference, access.credentials.as_ref())?;
    let max = len_u64(MAX_ARCHIVE_BYTES);
    let artifact = session.resolve_artifact(ArtifactKind::Script, max).await?;
    let expected = check_descriptor(&artifact.layer, max)?;
    let spec: Spec = serde_json::from_slice(&artifact.config)?;
    let scratch = scratch::create(&state.root, "script-pull")?;
    let layer = scratch.path().join("layer.tar");
    session.download(&artifact.layer, &layer).await?;
    let directory = scratch.path().to_owned();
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
            get(host).put(set_host),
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

// Writes the modules as files under `scratch` with fixed modes and returns the
// canonical tar of that tree, with its digest and size.
fn module_archive(modules: &[Module], scratch: &FilePath) -> Result<(PathBuf, ContentDigest, u64)> {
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
    let layer = scratch.join("layer.tar");
    snapshot.write_archive(&mut File::create(&layer)?)?;
    let size = fs::metadata(&layer)?.len();
    let digest = ContentDigest::read(File::open(&layer)?)?;
    Ok((layer, digest, size))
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

    let tree = scratch.join("tree");
    fs::create_dir(&tree)?;
    snapshot.publish(&Root::open(&tree)?, b"/modules", None, Durability::Unsynced)?;
    let mut modules = Vec::new();
    for entry in &snapshot.tree().entries {
        let name = String::from_utf8(entry.path.clone()).map_err(|error| {
            Error::invalid("a script module name is not UTF-8").with_source(error)
        })?;
        match entry.node {
            Node::Directory { .. } => {}
            Node::File { .. } => {
                let kind = ModuleKind::of(&name).ok_or_else(|| {
                    Error::invalid(format!("script module {name:?} has no known extension"))
                })?;
                let source = String::from_utf8(fs::read(tree.join("modules").join(&name))?)
                    .map_err(|error| {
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
