mod buckets_cases;
mod checkpoints_cases;
mod datasets_cases;
mod durables_cases;
mod edge_cases;
mod functions_cases;
mod groups_cases;
mod images_cases;
mod instances_cases;
mod networks_cases;
mod pools_cases;
mod projects_cases;
mod relationships_cases;
mod secrets_cases;
mod usage_cases;
mod volumes_cases;
mod workloads_cases;
mod workspaces_cases;

use std::collections::BTreeSet;

use axum::http::Method;
use capsid_attachment::selection::Purpose;
use capsid_controller::{Core, testing};
use capsid_core::{Category, testing::Result};
use capsid_egress::access::{
    Definition, Destination, Entry as EgressEntry, Limits, Operation,
    Permission as EgressPermission, Permissions, Policy, RemoveRequest as EgressRemoveRequest,
};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_job::builds::Sandbox;
use capsid_model::{
    ApiKeyId, CallId, IdempotentRequest, Instance, JobRunId, Launch, Name, ObservedState,
    ReporterId, RequestId, Resources, RunSpec, Valid, VolumeMount,
    access::{
        ADMIN, AccessQuery, CreateTokenRequest, GrantRequest, MEMBER, ObjectKind, ObjectTarget,
        RevokeRequest, SubjectTarget, Token,
    },
    admission::{
        Failure as HookFailure, HookSpec, Mode as HookMode, Operation as HookOperation,
        PutHookRequest, Target as HookTarget,
    },
    api::{
        ClaimRelease, CopyRequest, CreateRequest, Creation, InstanceRequest, RemoveRequest,
        RunRequest, SecretShareRequest, route,
    },
    bucket,
    bundle::{Bundle, Mount},
    ca::{self, AuthoritySpec},
    checkpoint,
    dataset::{self, Dataset, Entry, Manifest},
    durable::{ClassRequest, ClassSpec},
    edge::{ApiKey, Hosts, KeyGrant, RouteSpec},
    fault,
    fork::ForkRequest,
    function,
    image::{
        build::{Build, BuildRequest},
        request::{ImageRequest, Source},
        steps::StepTarget,
        version::{
            Origin, PruneRequest, RemoveRequest as ImageRemoveRequest,
            RollbackRequest as ImageRollbackRequest, ShareRequest, TagRequest,
        },
    },
    issuer::{IssuerKind, IssuerSpec},
    job::{RetryRequest, group},
    kind,
    kms::{self, KeySpec, KeyType},
    ledger,
    logs::{LogStream, SetSinkRequest, Sink, SinkStatus},
    oidc::ProviderUpdate,
    pool::{self, ChangeRequest, ClaimRequest},
    private_network::{Network, NetworkSpec},
    profile::{PolicyUpdate, ProfileUpdate},
    project,
    registry::{RegistryLogin, RegistryLogoutRequest},
    relocation::MoveRequest,
    script,
    testing::{image, image_id},
    time::UnixMillis,
    volume::{
        self, Filesystem,
        backup::{self, PolicyRequest, RestoreRequest},
    },
    workload::{
        self, Action, ActionRequest, DeployRequest, PlanRequest, PromoteRequest, RollbackRequest,
        ScaleRequest, TrafficRequest,
    },
    workspace::{self, Access, AttachRequest, DetachMode, DetachRequest, Quota},
};
use capsid_protocol::{ContentDigest, copy, identity::IssueRequest};
use capsid_store::{
    Scope, VersionRequest,
    testing::{keyring, new_instance, node, oidc, spec, valid_name},
};
use serde_json::json;

use crate::{
    access::Rule,
    control::{
        access, authorities, buckets, bundles, checkpoints, commits, datasets, durables, egress,
        events, faults, forks, functions, groups, hooks, image_builds, images, instances, issuers,
        kinds, kms as kms_keys, ledgers, log_sinks, networks, oidc as oidc_providers, pools,
        profiles, projects, registry_logins, relocations, scripts, secrets, tokens, top, usage,
        volumes, workloads, workspaces,
    },
    server,
    testing::{caller, root},
    tests::dispatch,
    tokens::Caller,
};

// Routes that the cross-project test does not call, with where their scoping
// is checked instead.
const EXEMPT: &[(&str, &str)] = &[
    (route::WHOAMI, "reports the caller's own relationships"),
    (
        route::RUNTIMES,
        "names no record; it reads which runtimes the online workers offer and the caller's project allows",
    ),
    (
        route::FILE_LINK,
        "the link is the credential, sealed with its project; scripts/test_public_api.py",
    ),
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
        route::SCRIPT_HOST,
        "names no record; it reads and writes the script host settings of the caller's own project",
    ),
    (
        route::IMAGE_UPLOAD,
        "an archive for the caller's own project, which only that project imports",
    ),
    (
        route::BUNDLE,
        "an import carries the bytes, which capsid-bundle checks against the digest",
    ),
    (
        route::SCRIPT_PULLS,
        "names no record; it deploys into the caller's own project, as a deploy does",
    ),
    (
        route::BUNDLE_PULLS,
        "names no record; it pulls into the caller's own project with that project's login",
    ),
    (
        route::CLUSTER_SSH_HOST_KEY,
        "the cluster's SSH host key, the same public key for every project",
    ),
    (
        route::SESSIONS,
        "lists a person's own sessions, or the scope's with session.read; capsid-store session tests",
    ),
    (
        route::SESSION_REVOKE,
        "ends the caller's own session, or one whose project grants the caller session.write",
    ),
    (
        route::CURRENT_SESSION_SSH_CERTIFICATE,
        "certifies only the caller's own session",
    ),
    (
        route::MCP,
        "names no record; each tool calls the API with the caller's bearer, as the CLI does",
    ),
    (
        route::MCP_PROJECT,
        "each tool calls the API with the caller's bearer in the project the path names, as the CLI does",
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

// Any host, so that only another project's route can refuse one.
fn project(core: &mut Core, name: &str) -> Result<project::Project> {
    core.store.put_profile(
        None,
        &valid_name("routed"),
        &ProfileUpdate {
            policy: PolicyUpdate {
                hosts: Some(Hosts::Any),
                ..PolicyUpdate::default()
            },
            ..ProfileUpdate::default()
        },
    )?;
    Ok(core.store.create_project(
        &project::CreateRequest {
            request_id: RequestId::new(),
            path: name.into(),
            kind: None,
            profile: Some(valid_name("routed")),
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
        permissions: Permissions::Only(vec![EgressPermission {
            destination: Destination::authority("example.com:443", None)?.into(),
            operation: Operation::Connect,
        }]),
        via: None,
        limits: Limits {
            concurrent: 2,
            requests: 10,
            bytes: 1024,
            lifetime_ms: 60_000,
            idle_ms: 10_000,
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

fn build_request(dockerfile: &ContentDigest) -> Result<BuildRequest> {
    Ok(serde_json::from_value(json!({
        "request_id": RequestId::new(),
        "name": "app",
        "dockerfile": {"path": "Dockerfile", "bundle": dockerfile},
        "resources": Resources::default(),
    }))?)
}

// Every route a project token reaches.
fn scoped_routes() -> Vec<&'static str> {
    let rules = server::routes().into_parts().1;
    route::ALL
        .iter()
        .copied()
        .filter(|pattern| {
            [Method::GET, Method::POST]
                .iter()
                .any(|method| match rules.rule(method, pattern) {
                    Some(Rule::Authenticated) => true,
                    Some(Rule::Act(check)) => !check.cluster,
                    _ => false,
                })
        })
        .collect()
}

// Project A's records, and project B's admin who reaches for them.
struct World {
    _temporary: tempfile::TempDir,

    core: Core,

    a: project::Project,

    b: project::Project,

    creation_request: RequestId,

    created: Creation,

    instance: Instance,

    data_request: RequestId,

    data: volume::Volume,

    backup: backup::Backup,

    network: Network,

    ledger: ledger::Ledger,

    fault: fault::Fault,

    reports: bucket::Bucket,

    dataset: Dataset,

    entry: EgressEntry,

    hello_version: script::Version,

    deploy_request: RequestId,

    service: workload::Spec,

    workload: workload::Workload,

    group_request: RequestId,

    group_spec: group::Spec,

    group: group::Group,

    checkpoint: checkpoint::Checkpoint,

    function_spec: function::Spec,

    call: function::Call,

    pool_spec: pool::Spec,

    claim_request: ClaimRequest,

    claim: pool::Claim,

    class_spec: ClassSpec,

    storage: Instance,

    workspace: workspace::Workspace,

    attachment: workspace::Attachment,

    bundle: Bundle,

    pull: ImageRequest,

    build: Build,

    step: ContentDigest,

    token: Token,

    before: Instance,

    caller: Caller,
}

impl World {
    fn create() -> Result<Self> {
        let temporary = tempfile::tempdir()?;
        let state_root = StateRoot::new(temporary.path().join("node"));
        let mut core = testing::core(&state_root)?;
        let a = project(&mut core, "team-a")?;
        let b = project(&mut core, "team-b")?;
        core.keyring = keyring(&mut core.store)?;

        // Project A's records.
        core.store.set_scope(Scope::Project(a.id));
        let creation_request = RequestId::new();
        let created = core
            .store
            .create_instance(new_instance(creation_request, spec("app")))?;
        core.store.observe_instance(
            created.instance.id,
            created.instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
            },
            UnixMillis::now(),
        )?;
        let fault = core.store.create_fault(
            RequestId::new(),
            Valid::create(serde_json::from_value(json!({
                "kind": "kill", "instance": "app", "duration_ms": 60_000,
            }))?)?,
            UnixMillis::now(),
        )?;
        let instance = core.store.find_instance(created.instance.id)?;
        let data_request = RequestId::new();
        let data = core.store.create_volume(
            data_request,
            Valid::create(volume_spec("data", Filesystem::Ext4))?,
            node(),
            UnixMillis::now(),
        )?;
        core.store
            .observe_volume(data.id, volume::State::Ready, UnixMillis::now())?;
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
                holders: Default::default(),
                addresses: Default::default(),
                imports: Default::default(),
            })?,
            UnixMillis::now(),
        )?;
        let dataset = core.store.create_dataset(
            RequestId::new(),
            &valid_name("weights"),
            UnixMillis::now(),
        )?;
        let reports = core.store.create_bucket(
            RequestId::new(),
            &valid_name("reports"),
            UnixMillis::now(),
        )?;
        core.store.put_object(
            reports.id,
            Valid::create(bucket::Write {
                key: "a.txt".to_owned(),
                digest: ContentDigest::of(b"a"),
                bytes: 1,
                content_type: bucket::DEFAULT_CONTENT_TYPE.to_owned(),
                metadata: Default::default(),
                conditions: Default::default(),
            })?,
            &[],
            None,
            UnixMillis::now(),
        )?;
        let ledger = core.store.create_ledger(
            RequestId::new(),
            Valid::create(ledger::Spec {
                name: valid_name("tasks"),
                max_mib: None,
                spread: None,
                keep_snapshots: None,
            })?,
            UnixMillis::now(),
        )?;
        let entry = core.store.put_egress(
            RequestId::new(),
            "agent",
            None,
            Valid::create(policy()?)?,
            UnixMillis::now(),
        )?;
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
        let group = core.store.create_job_group(
            group_request,
            Valid::create(group_spec.clone())?,
            UnixMillis::now(),
        )?;
        let checkpoint = core.store.create_checkpoint(
            &checkpoint::CreateRequest {
                request_id: RequestId::new(),
                instance: "app".into(),
                name: Some("snap".into()),
                keep_running: false,
                page_cache: None,
            },
            UnixMillis::from_ms(1),
        )?;
        let function_spec: function::Spec = serde_json::from_value(json!({
            "name":"square","image":"python","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        core.store.deploy_function(
            &Valid::create(function::DeployRequest {
                spec: function_spec.clone(),
                lease_ms: None,
            })?,
            spec("square"),
            UnixMillis::now(),
        )?;
        let call = CallId::new();
        core.store.submit_calls(
            "square",
            &function::SubmitRequest {
                calls: vec![function::NewCall {
                    id: call,
                    input: function::Stored {
                        format: function::Format::Json,
                        content: function::Content::Inline(b"{}".to_vec()),
                    },
                    parameters: Default::default(),
                    stream: false,
                }],
                keep_ms: None,
                batch: false,
            },
            UnixMillis::now(),
        )?;
        let call = core.store.find_call(call)?;
        let pool_spec: pool::Spec = serde_json::from_value(json!({
            "name":"agents","image":"python","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        core.store.deploy_pool(
            Valid::create(pool::DeployRequest {
                request_id: RequestId::new(),
                spec: pool_spec.clone(),
                recreate: false,
            })?,
            spec("agents"),
            UnixMillis::now(),
        )?;
        let claim_request = ClaimRequest {
            wait_ms: Some(5000),
            ..ClaimRequest::new(RequestId::new())
        };
        let claim = core.store.claim_pool(
            "agents",
            Valid::create(claim_request.clone())?,
            &BTreeSet::new(),
            UnixMillis::now(),
        )?;
        let class_spec: ClassSpec = serde_json::from_value(json!({
            "name":"chat","image":"python","port":8080,
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        core.store.create_durable_class(
            RequestId::new(),
            Valid::create(class_spec.clone())?,
            Some(spec("chat")),
            UnixMillis::now(),
        )?;
        core.store
            .activate_durable("chat", "room-1", UnixMillis::now(), &[])?;
        let shared = core.store.create_volume(
            RequestId::new(),
            Valid::create(volume_spec("shared", Filesystem::Ext4Quota))?,
            node(),
            UnixMillis::now(),
        )?;
        core.store
            .observe_volume(shared.id, volume::State::Ready, UnixMillis::now())?;
        let mut storage_spec = spec("storage");
        storage_spec.mounts.push(VolumeMount {
            volume: shared.id,
            target: workspace::STORAGE_TARGET.into(),
            read_only: false,
        });
        let storage = core
            .store
            .create_instance(new_instance(RequestId::new(), storage_spec))?
            .instance;
        let workspace = core.store.create_workspace(
            Valid::create(workspace::CreateRequest {
                request_id: RequestId::new(),
                name: valid_name("files"),
                storage: storage.id.to_string(),
                quota: Quota {
                    bytes: 64 * 1024,
                    inodes: 32,
                },
            })?,
            UnixMillis::now(),
        )?;
        core.store
            .observe_workspace_ready(workspace.id, storage.attempt, UnixMillis::now())?;
        let client = core
            .store
            .create_instance(new_instance(RequestId::new(), spec("client")))?
            .instance;
        let attachment = core.store.attach_workspace(
            "files",
            Valid::create(AttachRequest {
                request_id: RequestId::new(),
                instance: client.id.to_string(),
                expected_attempt: client.attempt,
                target: "/workspaces/result".into(),
                access: Access::ReadWrite,
            })?,
            UnixMillis::now(),
        )?;
        core.store.put_secret(
            RequestId::new(),
            &core.keyring,
            "token",
            None,
            b"private",
            UnixMillis::now(),
        )?;
        core.store
            .put_registry_login(&Valid::create(RegistryLogin {
                registry: "registry.example".into(),
                username: "operator".into(),
                secret: "token".parse()?,
            })?)?;
        core.store.put_hook(
            &"policy".parse()?,
            Valid::create(HookSpec {
                target: HookTarget::Script {
                    script: "policy".parse()?,
                },
                operations: [HookOperation::Deploy].into(),
                mode: HookMode::Validate,
                timeout_ms: 1_000,
                failure: HookFailure::Deny,
            })?,
        )?;
        core.store.put_route(
            &"web".parse()?,
            Valid::create(web_route("/")?)?,
            UnixMillis::from_ms(1),
        )?;
        core.store.create_api_key(
            RequestId::new(),
            &ApiKey {
                id: ApiKeyId::new(),
                project: core.store.project(),
                name: "app".parse()?,
                grant: KeyGrant::default(),
                created_at: UnixMillis::from_ms(1),
            },
            "00",
        )?;
        core.store.put_issuer(
            &"orders".parse()?,
            Valid::create(IssuerSpec {
                kind: IssuerKind::Postgres,
                admin_secret: "token".parse()?,
                roles: Vec::new(),
                lease_ms: 3_600_000,
                max_live: 10,
                guest_address: None,
            })?,
        )?;
        core.store.create_ca(
            &core.keyring,
            Valid::create(AuthoritySpec {
                name: "internal".parse()?,
                kind: ca::Kind::Tls,
                domains: vec!["internal.acme.example".to_owned()],
                principals: Vec::new(),
                default_lifetime_ms: None,
                max_lifetime_ms: None,
            })?,
            UnixMillis::from_ms(1),
        )?;
        core.store.create_kms_key(
            &core.keyring,
            Valid::create(KeySpec {
                name: "orders".parse()?,
                key_type: KeyType::Aes256Gcm,
                rotate_every_ms: None,
            })?,
            UnixMillis::from_ms(1),
        )?;
        core.store
            .create_oidc(&core.keyring, &oidc::provider(Some(a.id))?, None)?;
        let bundle = Bundle {
            id: ContentDigest::of(b"code"),
            size_bytes: 4,
        };
        core.store.record_bundle(&bundle)?;
        core.store.add_image_version(
            RequestId::new(),
            "local",
            VersionRequest::Build,
            &image('a', '0'),
            Origin::Import,
            UnixMillis::now(),
        )?;
        let step = StepTarget {
            key: ContentDigest::of(b"step"),
            shared: false,
        };
        let step = core
            .store
            .add_image_step(&step, &image('b', '0'), UnixMillis::now())?;
        let pull = ImageRequest {
            request_id: RequestId::new(),
            source: Source::Registry {
                reference: "registry.example/app:1".parse()?,
            },
        };
        dispatch(
            images::Start {
                request: pull.clone(),
            },
            &mut core,
        )?;
        let request = build_request(&bundle.id)?;
        let build = dispatch(
            image_builds::Accept {
                sandbox: Sandbox::compose(&core.store, &request)?,
                request,
            },
            &mut core,
        )?;
        let token = dispatch(
            tokens::Create {
                caller: root(),
                request: CreateTokenRequest {
                    request_id: RequestId::new(),
                    name: valid_name("deploy"),
                    role: Name::built_in(MEMBER),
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
        let caller = caller(&mut core.store, "intruder", b.id, ADMIN)?;
        core.store.act_for(caller.requester());

        Ok(Self {
            _temporary: temporary,
            core,
            a,
            b,
            creation_request,
            created,
            instance,
            data_request,
            data,
            backup,
            network,
            ledger,
            fault,
            reports,
            dataset,
            entry,
            hello_version,
            deploy_request,
            service,
            workload,
            group_request,
            group_spec,
            group,
            checkpoint,
            function_spec,
            call,
            pool_spec,
            claim_request,
            claim,
            class_spec,
            storage,
            workspace,
            attachment,
            bundle,
            pull,
            build,
            step: step.key,
            token,
            before,
            caller,
        })
    }

    // Nothing of project A changed.
    fn unchanged(&mut self) -> Result {
        self.core.store.set_scope(Scope::Project(self.a.id));
        let unchanged = self.core.store.find_instance("app")?;
        assert_eq!(unchanged.desired, self.before.desired);
        assert_eq!(unchanged.attempt, self.before.attempt);
        assert_eq!(self.core.store.find_volume("data")?.state, self.data.state);
        assert!(self.core.store.find_backup(self.backup.id).is_ok());
        assert!(self.core.store.find_private_network("app").is_ok());
        assert!(self.core.store.find_ledger("tasks").is_ok());
        assert!(self.core.store.find_fault(self.fault.id)?.active());
        assert_eq!(self.core.store.inspect_bucket("reports")?.objects, 1);
        let weights = self.core.store.inspect_dataset("weights")?;
        assert!(!weights.dataset.shared && weights.versions.is_empty());
        assert_eq!(
            self.core.store.find_script("hello")?.next_version,
            self.hello_version.number + 1
        );
        assert_eq!(
            self.core.store.find_workload("web")?.revision,
            self.workload.revision
        );
        assert!(self.core.store.find_job_group("batch").is_ok());
        assert!(self.core.store.find_checkpoint(self.checkpoint.id).is_ok());
        assert!(self.core.store.find_image("local").is_ok());
        assert_eq!(
            self.core.store.find_image_build(self.build.id())?,
            self.build
        );
        assert!(self.core.store.find_pool("agents").is_ok());
        assert!(self.core.store.inspect_function("square").is_ok());
        assert_eq!(
            self.core.store.find_call(self.call.id)?.state,
            self.call.state
        );
        assert_eq!(self.core.store.list_durables("chat")?.len(), 1);
        assert!(self.core.store.find_workspace("files").is_ok());
        assert!(self.core.store.inspect_secret("token").is_ok());
        assert_eq!(self.core.store.find_route("web")?.spec, web_route("/")?);
        assert_eq!(self.core.store.list_api_keys()?.len(), 1);
        assert!(self.core.store.inspect_issuer("orders").is_ok());
        assert_eq!(self.core.store.find_kms_key("orders")?.version, 1);
        assert_eq!(self.core.store.find_ca("internal")?.roots.len(), 1);
        assert!(self.core.store.find_oidc("okta").is_ok());
        assert_eq!(self.core.store.list_registry_logins()?.len(), 1);
        assert_eq!(self.core.store.list_bundles()?, vec![self.bundle.clone()]);
        assert!(
            self.core
                .store
                .find_token(self.token.id.to_string(), Scope::Project(self.a.id))
                .is_ok()
        );

        Ok(())
    }
}

fn web_route(path: &str) -> Result<RouteSpec> {
    Ok(serde_json::from_value(json!({
        "host": "web.example",
        "path": path,
        "target": {"kind": "service", "service": "web", "port": 80},
    }))?)
}

type Cases = fn(&mut World, &mut Coverage) -> Result;

const DOMAINS: &[Cases] = &[
    buckets_cases::cases,
    instances_cases::cases,
    volumes_cases::cases,
    networks_cases::cases,
    images_cases::cases,
    checkpoints_cases::cases,
    functions_cases::cases,
    pools_cases::cases,
    durables_cases::cases,
    workloads_cases::cases,
    groups_cases::cases,
    workspaces_cases::cases,
    secrets_cases::cases,
    edge_cases::cases,
    datasets_cases::cases,
    projects_cases::cases,
    usage_cases::cases,
    relationships_cases::cases,
];

// Project B's admin calls a domain's routes against records of project A,
// and each one answers as if A's record did not exist.
fn check(cases: Cases) -> Result {
    let mut world = World::create()?;
    cases(&mut world, &mut Coverage::default())?;
    world.unchanged()
}

// The test fails when a route a project token reaches has neither a case in
// some domain nor an exemption.
#[test]
fn test_every_scoped_route_has_a_cross_project_case() -> Result {
    let mut world = World::create()?;
    let mut cases = Coverage::default();
    for domain in DOMAINS {
        domain(&mut world, &mut cases)?;
    }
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
