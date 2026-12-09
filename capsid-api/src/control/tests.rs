use std::{collections::BTreeSet, fs, num::NonZeroU16};

use axum::http::Method;
use capsid_attachment::selection::Purpose;
use capsid_controller::{Core, Request, execute};
use capsid_core::{Category, testing::Result};
use capsid_egress::access::{
    Definition, Destination, Limits, Operation, Permission as EgressPermission, Policy,
    RemoveRequest,
};
use capsid_error::Error;
use capsid_host::StateLayout;
use capsid_model::{
    IdempotentRequest, JobRunId, Launch, Name, ObservedState, OperationKind, ReporterId, RequestId,
    RunSpec, Runtime, RuntimeMode, TransferId, Valid, VolumeMount,
    access::{
        ADMIN, AccessQuery, CreateTokenRequest, GrantRequest, MEMBER, ObjectKind, ObjectTarget,
        RevokeRequest, SubjectTarget,
    },
    admission::{
        Failure as HookFailure, HookSpec, Mode as HookMode, Operation as HookOperation,
        Target as HookTarget,
    },
    api::{CopyRequest, CreateRequest, InstanceRequest, RegistryLogin, RunRequest, route},
    bundle::{Bundle, Mount},
    checkpoint::{self, ForkRequest},
    durable::{ClassRequest, ClassSpec},
    image::{ImportRequest, pull::PullRequest},
    issuer::{IssuerSpec, PostgresIssuer},
    job::{RetryRequest, group},
    ledger::{self, AppendRequest, SnapshotRequest},
    logs::LogStream,
    pool::{self, ChangeRequest, ClaimRequest},
    private_network::NetworkSpec,
    project,
    relocation::MoveRequest,
    script,
    time::UnixMillis,
    volume::{
        self, Filesystem,
        backup::{self, PolicyRequest, RestoreRequest},
    },
    workload::{
        self, Action, DeployRequest, PlanRequest, PromoteRequest, RollbackRequest, ScaleRequest,
        TrafficRequest,
    },
    workspace::{self, Access, AttachRequest, DetachMode, DetachRequest, Quota},
};
use capsid_preparation::{self as preparation, BuilderConcurrency, testing::guest_assets};
use capsid_protocol::{ContentDigest, copy};
use capsid_runtime::testing::drivers;
use capsid_store::{
    ClassSource, NewInstance, Scope,
    testing::{boot, keyring, spec, valid_name},
};
use serde_json::json;

use crate::{
    access::{Rule, rule},
    control::{
        access, bundles, checkpoints, commits, durables, egress, events, groups, hooks, images,
        instances, issuers, ledgers, networks, pools, profiles, projects, registry_logins,
        relocations, scripts, secrets, tokens, usage, volumes, workloads, workspaces,
    },
    testing,
};

// Routes that the cross-project test does not call, with where their scoping
// is checked instead.
const EXEMPT: &[(&str, &str)] = &[
    (route::WHOAMI, "reports the caller's own relationships"),
    (
        route::ACTIVITY,
        "lists with the caller's project as its filter; capsid-store activity tests",
    ),
    (
        route::CLUSTER,
        "cluster status holds no project's records, and changing it needs a cluster admin",
    ),
    (
        route::RESTRICTION,
        "names no record; it reads and writes the restriction of the caller's own project",
    ),
    (
        route::ARTIFACT,
        "content-addressed bytes, not a record; using them needs the transfer that carried them",
    ),
    (
        route::PREPARED_IMAGE,
        "publishes an image in the caller's project only after the transfer holds its artifacts",
    ),
    (
        route::BUNDLE,
        "a push carries the bytes, which capsid-bundle checks against the digest",
    ),
];

#[derive(Default)]
struct Coverage {
    covered: BTreeSet<&'static str>,
}

impl Coverage {
    fn hidden<T>(&mut self, routes: &[&'static str], result: Result<T, Error>) {
        let error = result.err();
        let category = error.as_ref().map(Error::category);
        assert_eq!(category, Some(Category::NotFound), "{routes:?}: {error:?}");
        self.covered.extend(routes);
    }

    fn empty<T>(&mut self, routes: &[&'static str], result: Result<Vec<T>, Error>) -> Result {
        assert_eq!(result?.len(), 0, "{routes:?}");
        self.covered.extend(routes);
        Ok(())
    }

    // A replay of another project's request ID fails without its reply.
    fn refused<T>(&mut self, routes: &[&'static str], result: Result<T, Error>) {
        assert!(result.is_err(), "{routes:?}");
        self.covered.extend(routes);
    }
}

fn dispatch<R: Request>(request: R, core: &mut Core) -> Result<R::Reply, Error> {
    execute(request, core.context()?)
}

fn project(core: &mut Core, name: &str) -> Result<project::Project> {
    Ok(core.store.create_project(
        &project::CreateRequest {
            request_id: RequestId::new(),
            path: name.into(),
            kind: None,
            profile: None,
            labels: Default::default(),
        },
        UnixMillis::from_ms(1),
    )?)
}

fn idempotent() -> IdempotentRequest {
    IdempotentRequest {
        request_id: RequestId::new(),
    }
}

fn moving() -> MoveRequest {
    MoveRequest {
        request_id: RequestId::new(),
        node: None,
        force: false,
    }
}

fn instance_request() -> InstanceRequest {
    InstanceRequest {
        request_id: RequestId::new(),
        expected_attempt: None,
    }
}

fn policy() -> Result<Definition> {
    Ok(Definition::Policy(Policy {
        brokers: Default::default(),
        permissions: vec![EgressPermission {
            destination: Destination::authority("example.com:443", None)?,
            operation: Operation::Connect,
        }],
        limits: Limits {
            concurrent: 2,
            requests: 10,
            bytes: 1024,
            lifetime_seconds: 60,
            idle_seconds: 10,
        },
    }))
}

fn volume_spec(name: &str, filesystem: Filesystem) -> volume::Spec {
    volume::Spec {
        runtime: Default::default(),
        filesystem,
        name: valid_name(name),
        size_mib: 128,
        uid: 0,
        gid: 0,
    }
}

// Every route a project token reaches, as its pattern in `route.rs`.
fn scoped_routes() -> Vec<&'static str> {
    include_str!("../../../capsid-model/src/api/route.rs")
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            let named = line.split_once([':', ',']).is_some_and(|(name, _)| {
                let name = name.strip_prefix("pub const ").unwrap_or(name);
                !name.is_empty()
                    && name
                        .chars()
                        .all(|character| character.is_ascii_uppercase() || character == '_')
            });
            named.then(|| line.split('"').nth(1)).flatten()
        })
        .filter(|pattern| pattern.starts_with('/'))
        .filter(|pattern| {
            [Method::GET, Method::POST]
                .iter()
                .any(|method| match rule(method, pattern) {
                    Some(Rule::Authenticated) => true,
                    Some(Rule::Act(check)) => !check.cluster,
                    _ => false,
                })
        })
        .collect()
}

// Project B's member calls every scoped route against records of project A,
// and each one answers as if A's record did not exist. The test fails when a
// route a project token reaches has neither a case here nor an exemption.
#[test]
fn test_another_projects_records_read_as_missing_on_every_route() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("node");
    let mut core = capsid_controller::testing::core(&root)?;
    let assets = guest_assets(&temporary.path().join("assets"))?;
    core.images = preparation::Controller::open(
        &root,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        Some(&assets),
        BuilderConcurrency::default(),
    )?;
    let a = project(&mut core, "team-a")?;
    let b = project(&mut core, "team-b")?;
    core.keyring = keyring(&mut core.store)?;

    // Project A's records.
    core.store.set_scope(Scope::Project(a.id));
    let creation_request = RequestId::new();
    let created = core
        .store
        .create_instance(NewInstance::new(creation_request, spec("app")))?;
    core.store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    let instance = core.store.find_instance(created.instance.id)?;
    let data_request = RequestId::new();
    let data = core.store.create_volume(
        data_request,
        Valid::create(volume_spec("data", Filesystem::Ext4))?,
    )?;
    core.store.observe_volume(data.id, volume::State::Ready)?;
    let data = core.store.find_volume(data.id)?;
    let backup = core.store.create_backup(
        data.id,
        &backup::CreateRequest {
            request_id: RequestId::new(),
            name: Some("nightly".into()),
        },
        UnixMillis::now(),
    )?;
    let network = core.store.create_private_network(
        RequestId::new(),
        Valid::create(NetworkSpec {
            name: "app".parse()?,
            services: vec!["db:5432".parse()?],
            ordinals: Default::default(),
        })?,
    )?;
    let ledger = core.store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: valid_name("tasks"),
            limits: Default::default(),
        })?,
    )?;
    let entry =
        core.store
            .put_egress(RequestId::new(), "agent", None, Valid::create(policy()?)?)?;
    let script_spec: script::Spec =
        serde_json::from_value(json!({"name": "hello", "main": "index.js"}))?;
    let hello_version = core.store.deploy_script(
        RequestId::new(),
        Valid::create(script_spec)?,
        vec![script::Module {
            name: "index.js".to_owned(),
            kind: script::ModuleKind::Esm,
            source: "export default {}".to_owned(),
        }],
        UnixMillis::now(),
    )?;
    let deploy_request = RequestId::new();
    let service: workload::Spec = serde_json::from_value(json!({
        "name":"web","kind":"service","image":"fixture","egress":"none"
    }))?;
    let workload = core.store.deploy_workload(
        deploy_request,
        Valid::create(service.clone())?,
        UnixMillis::now(),
    )?;
    let group_request = RequestId::new();
    let group_spec = group::Spec {
        name: valid_name("batch"),
        concurrency: 2.try_into()?,
    };
    let group = core
        .store
        .create_job_group(group_request, Valid::create(group_spec.clone())?)?;
    let checkpoint = core.store.create_checkpoint(&checkpoint::CreateRequest {
        request_id: RequestId::new(),
        instance: "app".into(),
        name: Some("snap".into()),
    })?;
    let pool_spec: pool::Spec = serde_json::from_value(json!({
        "name":"agents","image":"python","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    core.store.create_pool(
        RequestId::new(),
        Valid::create(pool_spec.clone())?,
        format!("sha256:{}", "c".repeat(64)).parse()?,
        spec("agents"),
    )?;
    let claim_request = ClaimRequest {
        request_id: RequestId::new(),
        lease_ms: None,
        wait_ms: 5000,
    };
    let claim =
        core.store
            .claim_pool("agents", claim_request.clone(), &boot(), UnixMillis::now())?;
    let class_spec: ClassSpec = serde_json::from_value(json!({
        "name":"chat","image":"python","port":8080,
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    core.store.create_durable_class(
        RequestId::new(),
        Valid::create(class_spec.clone())?,
        ClassSource {
            manifest: format!("sha256:{}", "c".repeat(64)).parse()?,
            sandbox: spec("chat"),
        },
        UnixMillis::now(),
    )?;
    core.store
        .activate_durable("chat", "room-1", UnixMillis::now(), |_| true)?;
    let shared = core.store.create_volume(
        RequestId::new(),
        Valid::create(volume_spec("shared", Filesystem::Ext4Quota))?,
    )?;
    core.store.observe_volume(shared.id, volume::State::Ready)?;
    let mut storage_spec = spec("storage");
    storage_spec.mounts.push(VolumeMount {
        volume: shared.id,
        target: workspace::STORAGE_TARGET.into(),
        read_only: false,
    });
    let storage = core
        .store
        .create_instance(NewInstance::new(RequestId::new(), storage_spec))?
        .instance;
    let workspace = core.store.create_workspace(workspace::CreateRequest {
        request_id: RequestId::new(),
        name: valid_name("files"),
        storage: storage.id.to_string(),
        quota: Quota {
            bytes: 64 * 1024,
            inodes: 32,
        },
    })?;
    core.store
        .observe_workspace_ready(workspace.id, storage.attempt)?;
    let client = core
        .store
        .create_instance(NewInstance::new(RequestId::new(), spec("client")))?
        .instance;
    let attachment = core.store.attach_workspace(
        "files",
        AttachRequest {
            request_id: RequestId::new(),
            instance: client.id.to_string(),
            expected_attempt: client.attempt,
            target: "/workspaces/result".into(),
            access: Access::ReadWrite,
        },
    )?;
    core.store.put_secret(
        RequestId::new(),
        &core.keyring,
        "token",
        None,
        b"private",
        UnixMillis::now(),
    )?;
    core.store.put_registry_login(&RegistryLogin {
        registry: "registry.example".into(),
        username: "operator".into(),
        secret: "token".into(),
    })?;
    core.store.put_hook(
        "policy",
        HookSpec {
            target: HookTarget::Script {
                script: "policy".into(),
            },
            operations: [HookOperation::Deploy].into(),
            mode: HookMode::Validate,
            timeout_ms: 1_000,
            failure: HookFailure::Deny,
        },
    )?;
    core.store.put_issuer(
        "orders",
        IssuerSpec::Postgres(PostgresIssuer {
            admin_secret: "token".into(),
            roles: Vec::new(),
            lease_ms: 3_600_000,
            max_live: 10,
            guest_address: None,
        }),
    )?;
    let bundle = Bundle {
        id: ContentDigest::of(b"code"),
        size_bytes: 4,
    };
    core.store.record_bundle(&bundle)?;
    let archive = ContentDigest::read(&b"opaque archive"[..])?;
    fs::write(root.artifact(&archive), b"opaque archive")?;
    let import = ImportRequest {
        request_id: RequestId::new(),
        archive,
        name: "local".into(),
        reference: None,
        manifest: None,
        runtime: Runtime::Firecracker,
    };
    let preparation = core.images.import(a.id, import.clone())?;
    // The pull handler sets the request's project from the caller.
    let pull = PullRequest {
        request_id: RequestId::new(),
        reference: "registry.example/app:1".parse()?,
        runtime: Runtime::Firecracker,
        project: Some(a.id),
    };
    dispatch(
        images::Pull {
            request: pull.clone(),
        },
        &mut core,
    )?;
    let token = dispatch(
        tokens::Create {
            caller: testing::root(),
            request: CreateTokenRequest {
                request_id: RequestId::new(),
                name: "deploy".into(),
                role: MEMBER.into(),
                on: Some(ObjectTarget {
                    kind: ObjectKind::Project,
                    name: Some("team-a".into()),
                }),
                ttl_ms: 60_000,
            },
        },
        &mut core,
    )?
    .token;

    let before = core.store.find_instance("app")?;

    // Project B's admin.
    let caller = testing::caller(&mut core.store, "intruder", b.id, ADMIN)?;
    core.store.act_for(caller.requester());
    let mut cases = Coverage::default();

    // Instances, runs, and their streams.
    cases.empty(&[route::INSTANCES], dispatch(instances::List, &mut core))?;
    cases.refused(
        &[route::INSTANCES],
        dispatch(
            instances::Create {
                request: CreateRequest {
                    worker: None,
                    request_id: creation_request,
                    spec: spec("app"),
                },
                transfer: None,
            },
            &mut core,
        ),
    );
    let target = || instance.id.to_string();
    cases.hidden(
        &[route::INSTANCE],
        dispatch(instances::Get { target: target() }, &mut core),
    );
    cases.hidden(
        &[route::INSTANCE],
        dispatch(
            instances::Get {
                target: "app".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::OPERATION],
        dispatch(
            instances::GetOperation {
                id: created.operation.id,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::RUN],
        dispatch(
            instances::RunStatus {
                request_id: creation_request,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::RUN_CANCEL],
        dispatch(
            instances::CancelRun {
                request_id: creation_request,
            },
            &mut core,
        ),
    );
    cases.refused(
        &[route::RUNS],
        dispatch(
            instances::Run {
                request: RunRequest {
                    worker: None,
                    request_id: creation_request,
                    run: RunSpec {
                        name: valid_name("app"),
                        auto_remove: false,
                        tolerate: Default::default(),
                        launch: Launch::new("local".to_owned()),
                    },
                },
            },
            &mut core,
        ),
    );
    for (route, kind) in [
        (route::INSTANCE_STOP, OperationKind::Stop),
        (route::INSTANCE_REMOVE, OperationKind::Remove),
    ] {
        cases.hidden(
            &[route],
            dispatch(
                instances::Mutate {
                    target: target(),
                    request: instance_request(),
                    kind,
                },
                &mut core,
            ),
        );
    }
    cases.hidden(
        &[route::INSTANCE_START],
        dispatch(
            instances::Start {
                target: target(),
                request: instance_request(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_ATTEMPTS],
        dispatch(instances::Attempts { target: target() }, &mut core),
    );
    cases.hidden(
        &[route::INSTANCE_CREDENTIALS],
        dispatch(issuers::InstanceCredentials { target: target() }, &mut core),
    );
    cases.hidden(
        &[route::INSTANCE_ATTEMPT],
        dispatch(
            instances::GetAttempt {
                target: target(),
                attempt: instance.attempt,
            },
            &mut core,
        ),
    );
    for (routes, purpose) in [
        (
            &[
                route::INSTANCE_EXEC,
                route::INSTANCE_EXEC_SESSIONS,
                route::INSTANCE_EXEC_SESSION_ATTACH,
                route::INSTANCE_EXEC_STATUS,
            ][..],
            Purpose::Command,
        ),
        (
            &[route::INSTANCE_LOGS][..],
            Purpose::Logs {
                offset: 0,
                stream: LogStream::Application,
            },
        ),
        (&[route::INSTANCE_RESULT][..], Purpose::Result),
    ] {
        cases.hidden(
            routes,
            dispatch(
                instances::Select {
                    target: target(),
                    attempt: None,
                    purpose,
                },
                &mut core,
            ),
        );
    }
    cases.hidden(
        &[route::INSTANCE_EXEC],
        dispatch(
            bundles::Check {
                mounts: vec![Mount {
                    bundle: bundle.id.clone(),
                    target: "/app".into(),
                }],
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_FILES],
        dispatch(
            instances::CopyEndpoint {
                target: target(),
                request: CopyRequest {
                    expected_attempt: None,
                    request_id: RequestId::new(),
                    action: copy::Action::Download {
                        path: b"/etc/hostname".to_vec(),
                    },
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_COMMIT],
        dispatch(
            commits::Source {
                caller: caller.clone(),
                target: target(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_TCP],
        dispatch(
            instances::TcpAttach {
                target: target(),
                port: NonZeroU16::MIN,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_EGRESS],
        dispatch(egress::Status { target: target() }, &mut core),
    );
    cases.hidden(
        &[route::INSTANCE_MOVE],
        dispatch(
            relocations::Move {
                target: target(),
                request: moving(),
            },
            &mut core,
        ),
    );

    // Volumes and backups.
    cases.empty(&[route::VOLUMES], dispatch(volumes::List, &mut core))?;
    cases.refused(
        &[route::VOLUMES],
        dispatch(
            volumes::Create {
                request: serde_json::from_value(json!({
                    "request_id": data_request,
                    "spec": volume_spec("data", Filesystem::Ext4),
                }))?,
            },
            &mut core,
        ),
    );
    let volume = || data.id.to_string();
    cases.hidden(
        &[route::VOLUME],
        dispatch(volumes::Get { target: volume() }, &mut core),
    );
    cases.hidden(
        &[route::VOLUME_REMOVE],
        dispatch(
            volumes::Remove {
                target: volume(),
                request_id: RequestId::new(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_MOVE],
        dispatch(
            volumes::Move {
                target: volume(),
                request: moving(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_BACKUPS],
        dispatch(
            volumes::CreateBackup {
                target: volume(),
                request: backup::CreateRequest {
                    request_id: RequestId::new(),
                    name: None,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_BACKUPS],
        dispatch(
            volumes::ListBackups {
                volume: Some(volume()),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_BACKUP_POLICY],
        dispatch(
            volumes::SetPolicy {
                target: volume(),
                request: PolicyRequest {
                    request_id: RequestId::new(),
                    policy: None,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_RESTORE],
        dispatch(
            volumes::Restore {
                target: volume(),
                request: RestoreRequest {
                    request_id: RequestId::new(),
                    backup: backup.id.to_string(),
                    node: None,
                },
            },
            &mut core,
        ),
    );
    cases.empty(
        &[route::BACKUPS],
        dispatch(volumes::ListBackups { volume: None }, &mut core),
    )?;
    cases.hidden(
        &[route::BACKUP],
        dispatch(
            volumes::GetBackup {
                target: backup.id.to_string(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::BACKUP_REMOVE],
        dispatch(
            volumes::RemoveBackup {
                target: backup.id.to_string(),
                request_id: RequestId::new(),
            },
            &mut core,
        ),
    );

    // Private networks.
    cases.empty(&[route::NETWORKS], dispatch(networks::List, &mut core))?;
    let network_target = || network.id.to_string();
    cases.hidden(
        &[route::NETWORK],
        dispatch(
            networks::Get {
                target: network_target(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::NETWORK_STATUS],
        dispatch(
            networks::Status {
                target: network_target(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::NETWORK_REMOVE],
        dispatch(
            networks::Remove {
                target: network_target(),
                request_id: RequestId::new(),
            },
            &mut core,
        ),
    );

    // Images and bundles.
    cases.empty(&[route::IMAGE_CATALOG], dispatch(images::List, &mut core))?;
    cases.hidden(
        &[route::IMAGE],
        dispatch(
            images::Get {
                name: "local".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_SHARES],
        dispatch(
            images::Share {
                caller: caller.clone(),
                name: "local".into(),
                share: project::Share::Subtree,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_ARCHIVE],
        dispatch(
            images::Archive {
                name: "local".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_PUSHES],
        dispatch(
            images::Push {
                name: "local".into(),
                reference: "registry.example/team/app:1".parse()?,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_PREPARATION],
        dispatch(images::GetPreparation { id: preparation.id }, &mut core),
    );
    cases.refused(
        &[route::IMAGE_IMPORTS],
        dispatch(
            images::Import {
                request: import,
                transfer: TransferId::new(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_PULL],
        dispatch(
            images::PullStatus {
                request_id: pull.request_id,
            },
            &mut core,
        ),
    );
    cases.refused(
        &[route::IMAGE_PULLS],
        dispatch(
            images::Pull {
                request: PullRequest {
                    project: Some(b.id),
                    ..pull
                },
            },
            &mut core,
        ),
    );
    cases.empty(&[route::BUNDLES], dispatch(bundles::List, &mut core))?;
    cases.hidden(
        &[route::BUNDLE_REMOVE],
        dispatch(
            bundles::Remove {
                id: bundle.id.clone(),
            },
            &mut core,
        ),
    );

    // Checkpoints.
    cases.empty(
        &[route::CHECKPOINTS],
        dispatch(checkpoints::List, &mut core),
    )?;
    cases.hidden(
        &[route::CHECKPOINTS],
        dispatch(
            checkpoints::Create {
                request: checkpoint::CreateRequest {
                    request_id: RequestId::new(),
                    instance: target(),
                    name: None,
                },
            },
            &mut core,
        ),
    );
    let snapshot = || checkpoint.id.to_string();
    cases.hidden(
        &[route::CHECKPOINT],
        dispatch(checkpoints::Get { target: snapshot() }, &mut core),
    );
    cases.hidden(
        &[route::CHECKPOINT_RESTORE],
        dispatch(
            checkpoints::Restore {
                target: snapshot(),
                request: idempotent(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::CHECKPOINT_FORK],
        dispatch(
            checkpoints::Fork {
                target: snapshot(),
                request: ForkRequest {
                    request_id: RequestId::new(),
                    name: valid_name("fork"),
                    node: None,
                    labels: None,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::CHECKPOINT_EXPORT],
        dispatch(checkpoints::Export { target: snapshot() }, &mut core),
    );
    cases.hidden(
        &[route::CHECKPOINT_REMOVE],
        dispatch(
            checkpoints::Remove {
                target: snapshot(),
                request: idempotent(),
            },
            &mut core,
        ),
    );

    // Pools and claims.
    cases.empty(&[route::POOLS], dispatch(pools::List, &mut core))?;
    cases.hidden(
        &[route::POOLS],
        dispatch(
            pools::Create {
                request: pool::CreateRequest {
                    request_id: RequestId::new(),
                    spec: pool_spec,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::POOL],
        dispatch(
            pools::Get {
                target: "agents".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::POOL_MUTATE],
        dispatch(
            pools::Change {
                target: "agents".into(),
                request: ChangeRequest {
                    request_id: RequestId::new(),
                    change: pool::Change::Pause,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::POOL_CLAIM],
        dispatch(
            pools::Claim {
                target: "agents".into(),
                request: ClaimRequest {
                    request_id: RequestId::new(),
                    ..claim_request.clone()
                },
            },
            &mut core,
        ),
    );
    cases.refused(
        &[route::POOL_CLAIM],
        dispatch(
            pools::Claim {
                target: "agents".into(),
                request: claim_request,
            },
            &mut core,
        ),
    );
    let claimed = || claim.id.to_string();
    cases.hidden(
        &[route::CLAIM],
        dispatch(pools::ClaimStatus { target: claimed() }, &mut core),
    );
    cases.hidden(
        &[route::CLAIM_CANCEL],
        dispatch(pools::ClaimCancel { target: claimed() }, &mut core),
    );
    cases.hidden(
        &[route::CLAIM_RELEASE],
        dispatch(
            pools::Release {
                target: claimed(),
                attempt: instance.attempt,
            },
            &mut core,
        ),
    );

    // Durable sandboxes.
    cases.empty(
        &[route::DURABLE_CLASSES],
        dispatch(durables::ListClasses, &mut core),
    )?;
    let class_request = || ClassRequest {
        request_id: RequestId::new(),
        spec: class_spec.clone(),
    };
    cases.hidden(
        &[route::DURABLE_CLASSES],
        dispatch(
            durables::CreateClass {
                request: class_request(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS],
        dispatch(
            durables::GetClass {
                target: "chat".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS_UPDATE],
        dispatch(
            durables::UpdateClass {
                target: "chat".into(),
                request: class_request(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS_REMOVE],
        dispatch(
            durables::RemoveClass {
                target: "chat".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::DURABLES],
        dispatch(
            durables::List {
                class: "chat".into(),
            },
            &mut core,
        ),
    );
    let sandbox = || ("chat".to_owned(), "room-1".to_owned());
    cases.hidden(&[route::DURABLE], {
        let (class, key) = sandbox();
        dispatch(durables::Get { class, key }, &mut core)
    });
    cases.hidden(&[route::DURABLE_ACTIVATE], {
        let (class, key) = sandbox();
        dispatch(durables::Activate { class, key }, &mut core)
    });
    cases.hidden(&[route::DURABLE_RESTART], {
        let (class, key) = sandbox();
        dispatch(durables::Restart { class, key }, &mut core)
    });
    cases.hidden(&[route::DURABLE_REMOVE], {
        let (class, key) = sandbox();
        dispatch(durables::Remove { class, key }, &mut core)
    });

    // Workloads.
    cases.empty(&[route::WORKLOADS], dispatch(workloads::List, &mut core))?;
    cases.refused(
        &[route::WORKLOADS],
        dispatch(
            workloads::Deploy {
                request: DeployRequest {
                    request_id: deploy_request,
                    spec: service.clone(),
                    expect: None,
                },
            },
            &mut core,
        ),
    );
    // A plan sees only its own project, so A's service reads as a new one.
    let planned = dispatch(
        workloads::Plan {
            request: PlanRequest { spec: service },
        },
        &mut core,
    )?;
    assert_eq!(planned.action, Action::Create);
    assert!(planned.generation.is_none());
    cases.covered.insert(route::WORKLOAD_PLANS);
    // Project A's records changed, but B's caller reads only B's events.
    let events = dispatch(
        events::List {
            caller: caller.clone(),
            query: Default::default(),
        },
        &mut core,
    )?;
    assert!(events.events.iter().all(|event| event.project == b.id));
    cases.covered.insert(route::EVENTS);
    let web = || "web".to_owned();
    cases.hidden(
        &[route::WORKLOAD],
        dispatch(workloads::Get { target: web() }, &mut core),
    );
    cases.hidden(
        &[route::WORKLOAD],
        dispatch(
            workloads::Get {
                target: workload.id.to_string(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_REVISIONS],
        dispatch(workloads::Revisions { target: web() }, &mut core),
    );
    cases.hidden(
        &[route::WORKLOAD_RUNS],
        dispatch(workloads::JobRuns { target: web() }, &mut core),
    );
    cases.hidden(
        &[route::WORKLOAD_RUN],
        dispatch(
            workloads::JobRun {
                target: web(),
                run: JobRunId::new(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_RETRY],
        dispatch(
            workloads::JobRetry {
                target: web(),
                request: RetryRequest {
                    request_id: RequestId::new(),
                    allow_unknown: false,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_ROLLBACK],
        dispatch(
            workloads::Rollback {
                target: web(),
                request: RollbackRequest {
                    request_id: RequestId::new(),
                    revision: workload.revision,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_TRAFFIC],
        dispatch(
            workloads::Traffic {
                target: web(),
                request: TrafficRequest {
                    request_id: RequestId::new(),
                    percent: 25,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_PROMOTE],
        dispatch(
            workloads::Promote {
                target: web(),
                request: PromoteRequest {
                    request_id: RequestId::new(),
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_ACTION],
        dispatch(
            workloads::StartAction {
                target: web(),
                action: Name::create("flush")?,
                ordinal: None,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_ACTION_STATUS],
        dispatch(
            workloads::CheckActionInstance {
                target: web(),
                instance: instance.id,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_SCALE],
        dispatch(
            workloads::Scale {
                target: web(),
                request: ScaleRequest {
                    request_id: RequestId::new(),
                    replicas: 3,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_AUTOSCALE],
        dispatch(
            workloads::Autoscale {
                target: web(),
                mutation: serde_json::from_value(json!({
                    "request_id": RequestId::new(), "action": "pause"
                }))?,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_QUEUE],
        dispatch(workloads::Queue { target: web() }, &mut core),
    );
    cases.hidden(
        &[route::WORKLOAD_QUEUE],
        dispatch(
            workloads::QueueMutate {
                target: web(),
                mutation: serde_json::from_value(json!({
                    "request_id": RequestId::new(),
                    "operation": {"kind": "register", "reporter": ReporterId::new()},
                }))?,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_QUEUE_REPORT],
        dispatch(
            workloads::QueueReport {
                target: web(),
                report: serde_json::from_value(json!({
                    "authority": {
                        "reporter": ReporterId::new(),
                        "epoch": uuid::Uuid::new_v4(),
                        "policy_generation": 1,
                    },
                    "sequence": 1, "queued": 0, "active": 0,
                    "oldest_waiting_ms": null, "workers": [],
                }))?,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_REMOVE],
        dispatch(
            workloads::Remove {
                target: web(),
                request: workload::RemoveRequest {
                    request_id: RequestId::new(),
                    volumes: false,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_MOVE],
        dispatch(
            relocations::MoveService {
                target: web(),
                request: moving(),
            },
            &mut core,
        ),
    );

    // Job groups.
    cases.empty(&[route::JOB_GROUPS], dispatch(groups::List, &mut core))?;
    cases.refused(
        &[route::JOB_GROUPS],
        dispatch(
            groups::Create {
                request_id: group_request,
                spec: Valid::create(group_spec)?,
            },
            &mut core,
        ),
    );
    let batch = || group.id.to_string();
    cases.hidden(
        &[route::JOB_GROUP],
        dispatch(groups::Get { target: batch() }, &mut core),
    );
    cases.hidden(
        &[route::JOB_GROUP_SUBMIT],
        dispatch(
            groups::Submit {
                target: batch(),
                request_id: RequestId::new(),
                spec: Valid::create(serde_json::from_value(json!({
                    "name":"batch-1","kind":"job","image":"local","egress":"none"
                }))?)?,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::JOB_GROUP_CANCEL],
        dispatch(
            groups::Cancel {
                target: batch(),
                request: idempotent(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::JOB_GROUP_REMOVE],
        dispatch(
            groups::Remove {
                target: batch(),
                request: idempotent(),
            },
            &mut core,
        ),
    );

    // Workspaces.
    cases.empty(&[route::WORKSPACES], dispatch(workspaces::List, &mut core))?;
    cases.hidden(
        &[route::WORKSPACES],
        dispatch(
            workspaces::Create {
                request: workspace::CreateRequest {
                    request_id: RequestId::new(),
                    name: valid_name("copy"),
                    storage: storage.id.to_string(),
                    quota: Quota {
                        bytes: 64 * 1024,
                        inodes: 32,
                    },
                },
            },
            &mut core,
        ),
    );
    let files = || workspace.id.to_string();
    cases.hidden(
        &[route::WORKSPACE],
        dispatch(workspaces::Get { target: files() }, &mut core),
    );
    cases.hidden(
        &[route::WORKSPACE_ATTACH],
        dispatch(
            workspaces::Attach {
                target: files(),
                request: AttachRequest {
                    request_id: RequestId::new(),
                    instance: target(),
                    expected_attempt: instance.attempt,
                    target: "/workspaces/other".into(),
                    access: Access::ReadOnly,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKSPACE_ATTACHMENT],
        dispatch(workspaces::GetAttachment { id: attachment.id }, &mut core),
    );
    cases.hidden(
        &[route::WORKSPACE_DETACH],
        dispatch(
            workspaces::Detach {
                id: attachment.id,
                request: DetachRequest {
                    request_id: RequestId::new(),
                    mode: DetachMode::Revoke,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::WORKSPACE_REMOVE],
        dispatch(
            workspaces::Remove {
                target: files(),
                request_id: RequestId::new(),
            },
            &mut core,
        ),
    );

    // Secrets, registry logins, ledgers, and egress policies.
    cases.empty(&[route::SECRETS], dispatch(secrets::List, &mut core))?;
    cases.hidden(
        &[route::SECRET],
        dispatch(
            secrets::Inspect {
                name: "token".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::SECRET_REMOVE],
        dispatch(
            secrets::Remove {
                name: "token".into(),
            },
            &mut core,
        ),
    );
    cases.empty(&[route::ISSUERS], dispatch(issuers::List, &mut core))?;
    cases.empty(&[route::HOOKS], dispatch(hooks::List, &mut core))?;
    cases.hidden(
        &[route::HOOK_REMOVE],
        dispatch(
            hooks::Remove {
                name: "policy".into(),
            },
            &mut core,
        ),
    );
    // Setting a hook of that name makes one in the caller's own project.
    let own = dispatch(
        hooks::Put {
            name: "policy".into(),
            spec: HookSpec {
                target: HookTarget::Script {
                    script: "policy".into(),
                },
                operations: [HookOperation::Run].into(),
                mode: HookMode::Validate,
                timeout_ms: 1_000,
                failure: HookFailure::Deny,
            },
        },
        &mut core,
    )?;
    assert_ne!(own.project, a.id);
    cases.covered.insert(route::HOOK);
    dispatch(
        hooks::Remove {
            name: "policy".into(),
        },
        &mut core,
    )?;
    cases.hidden(
        &[route::ISSUER],
        dispatch(
            issuers::Inspect {
                name: "orders".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::ISSUER_REMOVE],
        dispatch(
            issuers::Remove {
                name: "orders".into(),
            },
            &mut core,
        ),
    );
    cases.empty(
        &[route::REGISTRY_LOGINS],
        dispatch(registry_logins::List, &mut core),
    )?;
    let logout = dispatch(
        registry_logins::Remove {
            registry: "registry.example".into(),
        },
        &mut core,
    )?;
    assert!(!logout.removed);
    cases.covered.insert(route::REGISTRY_LOGOUT);
    cases.empty(&[route::LEDGERS], dispatch(ledgers::List, &mut core))?;
    cases.empty(&[route::SCRIPTS], dispatch(scripts::List, &mut core))?;
    let hello = || "hello".to_owned();
    cases.hidden(
        &[route::SCRIPT],
        dispatch(scripts::Get { target: hello() }, &mut core),
    );
    cases.hidden(
        &[route::SCRIPT_ROLLBACK],
        dispatch(
            scripts::Rollback {
                target: hello(),
                request: script::RollbackRequest {
                    request_id: RequestId::new(),
                    version: None,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::SCRIPT_REMOVE],
        dispatch(scripts::Remove { target: hello() }, &mut core),
    );
    let tasks = || ledger.id.to_string();
    cases.hidden(
        &[route::LEDGER],
        dispatch(ledgers::Get { target: tasks() }, &mut core),
    );
    cases.hidden(
        &[route::LEDGER_REMOVE],
        dispatch(
            ledgers::Remove {
                target: tasks(),
                request_id: RequestId::new(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::LEDGER_ENTRIES],
        dispatch(
            ledgers::Append {
                target: tasks(),
                request: AppendRequest {
                    request_id: RequestId::new(),
                    data: json!({}),
                    expected_next: None,
                    lease: None,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::LEDGER_ENTRIES],
        dispatch(
            ledgers::Read {
                target: tasks(),
                query: Default::default(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::LEDGER_SNAPSHOT],
        dispatch(
            ledgers::Snapshot {
                target: tasks(),
                request: SnapshotRequest {
                    request_id: RequestId::new(),
                    index: 0,
                    data: json!({}),
                    lease: None,
                },
            },
            &mut core,
        ),
    );
    cases.empty(
        &[route::EGRESS],
        dispatch(egress::List { after: None }, &mut core),
    )?;
    cases.hidden(
        &[route::EGRESS_NAME],
        dispatch(
            egress::Named {
                name: "agent".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::EGRESS_REVISION],
        dispatch(
            egress::Revision {
                reference: entry.reference,
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::EGRESS_REMOVE],
        dispatch(
            egress::Remove {
                request: RemoveRequest {
                    request_id: RequestId::new(),
                    reference: entry.reference,
                },
            },
            &mut core,
        ),
    );

    // Projects and tokens.
    let listed = dispatch(
        projects::List {
            caller: caller.clone(),
            selector: Default::default(),
        },
        &mut core,
    )?;
    assert_eq!(
        listed.iter().map(|project| project.id).collect::<Vec<_>>(),
        [b.id]
    );
    cases.covered.insert(route::PROJECTS);
    cases.hidden(
        &[route::PROJECT],
        dispatch(
            projects::Get {
                caller: caller.clone(),
                target: "team-a".into(),
            },
            &mut core,
        ),
    );
    let missing = dispatch(
        projects::Get {
            caller: caller.clone(),
            target: "team-z".into(),
        },
        &mut core,
    )
    .err()
    .ok_or("a missing project was found")?;
    let hidden = dispatch(
        projects::Get {
            caller: caller.clone(),
            target: a.id.to_string(),
        },
        &mut core,
    )
    .err()
    .ok_or("another project was found")?;
    assert_eq!(
        hidden.to_string().replace(&a.id.to_string(), "team-z"),
        missing.to_string()
    );
    // B's admin changes projects below B only, and names no profile or role
    // that A owns.
    let other = || "team-a".to_owned();
    let owner = || Some("team-a".to_owned());
    cases.hidden(
        &[route::PROJECT_REMOVE],
        dispatch(
            projects::Remove {
                caller: caller.clone(),
                target: other(),
                request: project::RemoveRequest {
                    request_id: RequestId::new(),
                    purge: true,
                },
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::PROJECT_SUSPEND],
        dispatch(
            projects::Suspend {
                caller: caller.clone(),
                target: other(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::PROJECT_RESUME],
        dispatch(
            projects::Resume {
                caller: caller.clone(),
                target: other(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::PROJECT_ROTATE_KEY],
        dispatch(
            projects::RotateKey {
                caller: caller.clone(),
                target: other(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::PROFILES],
        dispatch(
            profiles::List {
                caller: caller.clone(),
                owner: owner(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::PROFILE],
        dispatch(
            profiles::Put {
                caller: caller.clone(),
                owner: owner(),
                name: "plan".into(),
                update: Default::default(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::PROFILE_REMOVE],
        dispatch(
            profiles::Remove {
                caller: caller.clone(),
                owner: owner(),
                name: "plan".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::ROLES],
        dispatch(
            access::Roles {
                caller: caller.clone(),
                owner: owner(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::ROLE],
        dispatch(
            access::GetRole {
                caller: caller.clone(),
                owner: owner(),
                name: "reader".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::ROLE_REMOVE],
        dispatch(
            access::RemoveRole {
                caller: caller.clone(),
                owner: owner(),
                name: "reader".into(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::TOKENS],
        dispatch(
            tokens::Create {
                caller: caller.clone(),
                request: CreateTokenRequest {
                    request_id: RequestId::new(),
                    name: "stolen".into(),
                    role: ADMIN.into(),
                    on: Some(ObjectTarget {
                        kind: ObjectKind::Project,
                        name: Some("team-a".into()),
                    }),
                    ttl_ms: 60_000,
                },
            },
            &mut core,
        ),
    );
    let listed = dispatch(
        tokens::List {
            caller: caller.clone(),
        },
        &mut core,
    )?;
    assert!(
        listed.iter().all(|token| token.project == Some(b.id)),
        "{listed:?}"
    );
    cases.hidden(
        &[route::TOKEN],
        dispatch(
            tokens::Get {
                caller: caller.clone(),
                target: token.id.to_string(),
            },
            &mut core,
        ),
    );
    cases.hidden(
        &[route::TOKEN_REVOKE],
        dispatch(
            tokens::Revoke {
                caller: caller.clone(),
                target: token.id.to_string(),
            },
            &mut core,
        ),
    );

    // Usage that project A's records accrued.
    let sampled = UnixMillis::now();
    core.store.sample_usage(sampled)?;
    core.store.sample_usage(sampled.after(60_000))?;
    let scope = core.store.scope();
    core.store.set_scope(Scope::Project(a.id));
    let metered = dispatch(
        usage::Totals {
            query: Default::default(),
        },
        &mut core,
    )?;
    core.store.set_scope(scope);
    assert!(!metered.is_empty(), "project A accrued no usage");
    cases.empty(
        &[route::USAGE],
        dispatch(
            usage::Totals {
                query: Default::default(),
            },
            &mut core,
        ),
    )?;

    // Relationships on project A and its records.
    let deploy: SubjectTarget = format!("token/{}", token.id).parse()?;
    for object in ["project/team-a", "instance/app", "volume/data"] {
        cases.hidden(
            &[route::ACCESS],
            dispatch(
                access::List {
                    caller: caller.clone(),
                    query: AccessQuery {
                        object: Some(object.into()),
                        subject: None,
                    },
                },
                &mut core,
            ),
        );
        cases.hidden(
            &[route::ACCESS],
            dispatch(
                access::Grant {
                    caller: caller.clone(),
                    request: GrantRequest {
                        request_id: RequestId::new(),
                        role: MEMBER.into(),
                        object: object.parse()?,
                        subject: deploy.clone(),
                        ttl_ms: None,
                    },
                },
                &mut core,
            ),
        );
        cases.hidden(
            &[route::ACCESS_REVOKE],
            dispatch(
                access::Revoke {
                    caller: caller.clone(),
                    request: RevokeRequest {
                        role: MEMBER.into(),
                        object: object.parse()?,
                        subject: deploy.clone(),
                    },
                },
                &mut core,
            ),
        );
    }
    let listed = dispatch(
        access::List {
            caller,
            query: AccessQuery::default(),
        },
        &mut core,
    )?;
    assert!(
        listed
            .iter()
            .all(|relationship| relationship.project == Some(b.id)),
        "{listed:?}"
    );

    // Nothing of project A changed.
    core.store.set_scope(Scope::Project(a.id));
    let unchanged = core.store.find_instance("app")?;
    assert_eq!(unchanged.desired, before.desired);
    assert_eq!(unchanged.attempt, before.attempt);
    assert_eq!(core.store.find_volume("data")?.state, data.state);
    assert!(core.store.find_backup(backup.id).is_ok());
    assert!(core.store.find_private_network("app").is_ok());
    assert!(core.store.find_ledger("tasks").is_ok());
    assert_eq!(
        core.store.find_script("hello")?.next_version,
        hello_version.number + 1
    );
    assert_eq!(core.store.find_workload("web")?.revision, workload.revision);
    assert!(core.store.find_job_group("batch").is_ok());
    assert!(core.store.find_checkpoint(checkpoint.id).is_ok());
    assert!(core.store.find_pool("agents").is_ok());
    assert_eq!(core.store.list_durables("chat")?.len(), 1);
    assert!(core.store.find_workspace("files").is_ok());
    assert!(core.store.get_secret("token")?.is_some());
    assert!(core.store.inspect_issuer("orders").is_ok());
    assert_eq!(core.store.list_registry_logins()?.len(), 1);
    assert_eq!(core.store.list_bundles()?, vec![bundle]);
    assert!(
        core.store
            .find_token(token.id.to_string(), Scope::Project(a.id))
            .is_ok()
    );

    for (route, _) in EXEMPT {
        assert!(
            !cases.covered.contains(route),
            "{route} is exempt and covered"
        );
    }
    let routes = scoped_routes();
    assert!(
        routes.len() > 100,
        "only {} scoped routes found",
        routes.len()
    );
    let uncovered: Vec<_> = routes
        .into_iter()
        .filter(|route| {
            !cases.covered.contains(route) && !EXEMPT.iter().any(|(exempt, _)| exempt == route)
        })
        .collect();
    assert!(
        uncovered.is_empty(),
        "routes without a cross-project case: {uncovered:?}"
    );
    Ok(())
}
