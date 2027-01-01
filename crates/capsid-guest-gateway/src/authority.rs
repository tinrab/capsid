use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
};

use capsid_artifact::payload;
use capsid_attachment as attachment;
use capsid_authority::Commits;
use capsid_cluster_registry::placement::{placement_candidates, shown_labels, worker_inventory};
use capsid_database::target::Target;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    BucketId, DURABLE_KEY, DesiredState, FunctionId, Instance, InstanceSpec, LedgerId, Name,
    NodeId, Valid, Validate as _,
    access::{Action, Object, Subject, Verb},
    bucket::{Access, Bucket, HOLDERS},
    ca::{self, CertificateKind},
    durable::SandboxCall,
    event::{self, DEFAULT_LIMIT, MAX_LIMIT},
    function::Next,
    kind::Reconciler,
    kms,
    ledger::{self, Binding, ListedShard},
    script::{self, Claimed, Script},
    time::UnixMillis,
};
use capsid_protocol::identity::IssueRequest;
use capsid_store::{ControllerStore, EventFilter, Holder, Parent, Readable, Scope};
use capsid_workload::functions::{self, Step};
use tokio::time::{self, Instant};

use crate::{
    Admitted, BlobAdmission, BucketOperation, CaOperation, FunctionOperation, GuestCall,
    GuestOperation, GuestReply, KindOperation, Reach, ReadableObject, ScriptOperation,
    blobs::{self, BlobAccess},
    children,
};

// A sandbox that was asked to stop may still say how its calls ended, its
// worker may still seal the checkpoint that stops it, and a management VM
// may still open its volumes.
fn after_stop(operation: &GuestOperation) -> bool {
    matches!(
        operation,
        GuestOperation::Function(
            FunctionOperation::Report(_)
                | FunctionOperation::KeepPart { function: None, .. }
                | FunctionOperation::RecordStep { .. }
        ) | GuestOperation::CheckpointKey(_)
            | GuestOperation::VolumeKey(_)
    )
}

pub fn execute(
    root: &StateRoot,
    store: &mut ControllerStore,
    keyring: &Keyring,
    node: NodeId,
    call: &GuestCall,
    now: UnixMillis,
) -> Result<GuestReply> {
    let instance = store.find_instance(call.instance)?;
    if instance.worker != node
        || instance.attempt != call.attempt
        || instance.desired != DesiredState::Running && !after_stop(&call.operation)
    {
        return Err(Error::conflict(
            "guest call does not belong to the current running attempt",
        ));
    }

    // A guest acts in its instance's project: the images, receipts, and
    // records its calls name resolve there. Guest calls arrive unscoped.
    store.in_scope(Scope::Project(instance.project), |store| {
        let caller = acting(store, &instance, call.script.as_deref())?;
        dispatch(root, store, keyring, &caller, &call.operation, now)
    })
}

// Who a guest call acts as: its instance, or the script of the instance's
// project that its script host runs the request for.
struct Caller<'a> {
    instance: &'a Instance,

    script: Option<(Script, script::Spec)>,
}

impl Caller<'_> {
    fn parent(&self) -> Parent<'_> {
        match &self.script {
            Some((script, spec)) => Parent::Script {
                host: self.instance,
                script: script.id,
                spec,
            },
            None => Parent::Instance(self.instance),
        }
    }

    fn calls(&self, function: &str) -> bool {
        match &self.script {
            Some((_, spec)) => spec.functions.values().any(|own| own.as_str() == function),
            None => self
                .instance
                .spec
                .functions
                .iter()
                .any(|own| own.as_str() == function),
        }
    }

    // What the caller binds of one kind: a script by its own names in `env`,
    // an instance as its launch lists them.
    fn bindings<'c, B>(
        &'c self,
        script: impl FnOnce(&'c script::Spec) -> &'c BTreeMap<String, B>,
        instance: impl FnOnce(&'c InstanceSpec) -> &'c [B],
    ) -> Vec<&'c B> {
        match &self.script {
            Some((_, spec)) => script(spec).values().collect(),
            None => instance(&self.instance.spec).iter().collect(),
        }
    }

    // What the caller may do with the authority `name`.
    fn ca(&self, name: &Name) -> Option<ca::Access> {
        self.bindings(|spec| &spec.ca, |spec| &spec.ca)
            .into_iter()
            .find(|binding| binding.name == *name)
            .map(|binding| binding.access)
    }

    // Whether the instance's certificate files ask the authority `name` for
    // every name of `request`, which lets the guest agent issue them
    // without a binding.
    fn delivers(&self, name: &Name, request: &IssueRequest) -> bool {
        self.script.is_none()
            && request.csr.is_none()
            && self.instance.spec.identity.certificates.iter().any(|file| {
                file.ca == name.as_str()
                    && request.names.iter().all(|asked| file.names.contains(asked))
            })
    }

    fn kms(&self, name: &Name) -> Option<kms::Access> {
        self.bindings(|spec| &spec.kms, |spec| &spec.kms)
            .into_iter()
            .find(|binding| binding.name == *name)
            .map(|binding| binding.access)
    }

    // What the caller may do with the bucket `name`, and the bucket's ID when
    // the binding is pinned to one. A script reads and writes the buckets it
    // binds.
    fn bucket(&self, name: &Name) -> Option<(Access, Option<BucketId>)> {
        match &self.script {
            Some((_, spec)) => spec
                .buckets
                .values()
                .any(|bound| bound == name)
                .then_some((Access::Write, None)),
            None => self
                .instance
                .spec
                .buckets
                .iter()
                .find(|binding| binding.name == *name)
                .map(|binding| (binding.access, binding.bucket)),
        }
    }

    fn script_ledger(&self, name: &str) -> Result<Binding> {
        let Some((script, spec)) = &self.script else {
            return Err(Error::denied(
                "only a script binds ledgers by its own names",
            ));
        };
        spec.ledgers.get(name).cloned().ok_or_else(|| {
            Error::not_found(format!("script {} binds no ledger {name}", script.name))
        })
    }

    // The ledger that a replica binds as `name`, and as which reader.
    fn replica_ledger(
        &self,
        store: &ControllerStore,
        name: &Name,
        allows: impl FnOnce(&Binding) -> bool,
        refusal: &str,
    ) -> Result<(LedgerId, Option<&Name>)> {
        let binding = self
            .instance
            .spec
            .ledgers
            .iter()
            .find(|binding| self.script.is_none() && binding.name == *name)
            .ok_or_else(|| Error::not_found(format!("the sandbox binds no ledger {name}")))?;
        if !allows(binding) || store.replica_workload(self.instance.id)?.is_none() {
            return Err(Error::denied(format!("ledger {name}: {refusal}")));
        }

        let ledger = binding
            .ledger
            .ok_or_else(|| Error::internal("ledger binding was not pinned"))?;
        Ok((ledger, binding.reader.as_ref()))
    }

    // The ledger whose shards Capsid divides among the replicas of the caller's
    // service.
    fn assigned_ledger(
        &self,
        store: &ControllerStore,
        name: &Name,
    ) -> Result<(LedgerId, Option<&Name>)> {
        let refusal =
            "shards are assigned only to replicas of a service that binds it with assign = true";
        self.replica_ledger(store, name, |binding| binding.assign, refusal)
    }

    // The ledger that the caller's service reads under a name of its own.
    fn read_ledger(&self, store: &ControllerStore, name: &Name) -> Result<(LedgerId, &Name)> {
        let refusal = "only replicas of a service that binds it with a reader say how far it is";
        let bound =
            self.replica_ledger(store, name, |binding| binding.reader.is_some(), refusal)?;
        let (ledger, Some(reader)) = bound else {
            return Err(Error::denied(refusal));
        };
        Ok((ledger, reader))
    }

    // Refuses unless the caller binds `ledger` to append.
    fn appends_to(&self, ledger: LedgerId) -> Result<()> {
        let bindings = self.bindings(|spec| &spec.ledgers, |spec| &spec.ledgers);
        if bindings.iter().any(|binding| {
            binding.ledger == Some(ledger) && binding.access == ledger::Access::Append
        }) {
            return Ok(());
        }
        Err(Error::denied(format!(
            "the caller doesn't bind ledger {ledger} to append"
        )))
    }

    fn events(&self) -> &BTreeSet<event::Kind> {
        match &self.script {
            Some((_, spec)) => &spec.events,
            None => &self.instance.spec.events,
        }
    }
}

fn acting<'a>(
    store: &ControllerStore,
    instance: &'a Instance,
    script: Option<&str>,
) -> Result<Caller<'a>> {
    let script = match script {
        None => None,
        Some(_) if !store.is_script_host(instance.id)? => {
            return Err(Error::denied("only a script host acts for a script"));
        }
        Some(name) => Some(store.acting_script(name)?),
    };
    Ok(Caller { instance, script })
}

fn dispatch(
    root: &StateRoot,
    store: &mut ControllerStore,
    keyring: &Keyring,
    caller: &Caller<'_>,
    operation: &GuestOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    let instance = caller.instance;
    Ok(match operation {
        GuestOperation::Child(operation) => {
            children::execute(root, store, caller.parent(), operation, now)?
        }
        GuestOperation::Function(operation) => function(root, store, caller, operation, now)?,
        GuestOperation::Script(operation) => script(store, keyring, instance, operation, now)?,
        GuestOperation::Workload => GuestReply::Workload(store.acting_workload(instance)?.id),
        GuestOperation::Kind(operation) => kind(store, caller, operation, now)?,
        GuestOperation::Token(request) => {
            let root = keyring.root()?;
            GuestReply::Token(store.issue_identity_token(&root, instance, request, now)?)
        }
        GuestOperation::Certificate(request) => {
            let root = keyring.root()?;
            GuestReply::Certificate(Box::new(
                store.issue_identity_certificate(&root, instance, request, now)?,
            ))
        }
        GuestOperation::Secrets(request) => {
            GuestReply::Secrets(store.deliver_secrets(keyring, instance, request)?)
        }
        GuestOperation::Credentials(_) => {
            GuestReply::Credentials(store.deliver_credentials(keyring, instance, now)?)
        }
        GuestOperation::Events(query) => GuestReply::Events(events(store, caller, query, now)?),
        GuestOperation::Service { name, .. } => {
            let nodes = worker_inventory(root, store)?.map_or_else(Vec::new, |(_, nodes)| nodes);
            GuestReply::Service(store.private_service_view(
                instance.id,
                name,
                &shown_labels(&nodes),
            )?)
        }
        GuestOperation::Durable { class, key } => {
            GuestReply::Durable(durable(root, store, instance, class, key, now)?)
        }
        GuestOperation::Buckets => GuestReply::Buckets(buckets(store, caller)?),
        GuestOperation::Bucket { bucket, operation } => {
            bucket_operation(store, caller, bucket, operation, now)?
        }
        GuestOperation::Ca { name, operation } => ca(store, keyring, caller, name, operation, now)?,
        GuestOperation::Kms { name, operation } => {
            GuestReply::Kms(kms(store, keyring, caller, name, operation)?)
        }
        GuestOperation::AnswerStop => {
            GuestReply::Handover(store.answer_handover(instance.id, instance.attempt, now)?)
        }
        GuestOperation::ScriptLedger { name } => GuestReply::Ledger(caller.script_ledger(name)?),
        GuestOperation::Shards {
            ledger,
            ready,
            asked_ms,
            ..
        } => GuestReply::AssignedShards(store.assigned_shards(
            instance,
            caller.assigned_ledger(store, ledger)?,
            ready,
            *asked_ms,
            now,
        )?),
        GuestOperation::ReportReader { ledger, report } => {
            let (ledger, reader) = caller.read_ledger(store, ledger)?;
            store.report_reader(ledger, reader, report)?;
            GuestReply::Done
        }
        GuestOperation::CreateLedgerShards { ledger, request } => {
            caller.appends_to(*ledger)?;
            let shards = store.create_shards(*ledger, request.request_id, &request.shards, now)?;
            GuestReply::LedgerShards(shards.iter().map(ListedShard::of).collect())
        }
        GuestOperation::KeepSnapshotObjects {
            ledger,
            shard,
            index,
            objects,
        } => {
            caller.appends_to(*ledger)?;
            store.keep_snapshot_objects(*ledger, *shard, *index, objects, now)?;
            GuestReply::Done
        }
        GuestOperation::CheckpointKey(checkpoint) => GuestReply::Key(
            store
                .checkpoint_key(keyring, instance.attempt, *checkpoint)?
                .expose()
                .to_vec(),
        ),
        GuestOperation::VolumeKey(volume) => GuestReply::Key(
            store
                .volume_key(keyring, instance.worker, instance.id, *volume)?
                .expose()
                .to_vec(),
        ),
    })
}

fn ca(
    store: &ControllerStore,
    keyring: &Keyring,
    caller: &Caller<'_>,
    name: &Name,
    operation: &CaOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    let access = caller.ca(name);
    let scope = Scope::Project(caller.instance.project);
    match operation {
        CaOperation::Bundle if access.is_some() => Ok(GuestReply::Bundle(ca::Bundle {
            bundle: store.ca_bundle(scope, name.as_str(), now)?,
        })),
        CaOperation::Issue(request)
            if access == Some(ca::Access::Issue) || caller.delivers(name, request) =>
        {
            Ok(GuestReply::Issued(store.issue_ca_certificate(
                keyring,
                scope,
                name.as_str(),
                request,
                now,
            )?))
        }
        CaOperation::SignHost(request) if access == Some(ca::Access::Issue) => {
            Ok(GuestReply::Signed(store.sign_ca_ssh_certificate(
                keyring,
                scope,
                name.as_str(),
                CertificateKind::Host,
                request,
                now,
            )?))
        }
        CaOperation::Issue(_) | CaOperation::SignHost(_) if access.is_some() => Err(Error::denied(
            format!("the caller binds certificate authority {name} only to trust it"),
        )),
        _ => Err(Error::denied(format!(
            "the caller doesn't bind certificate authority {name}"
        ))),
    }
}

fn kms(
    store: &ControllerStore,
    keyring: &Keyring,
    caller: &Caller<'_>,
    name: &Name,
    operation: &kms::Operation,
) -> Result<kms::Answer> {
    let Some(access) = caller.kms(name) else {
        return Err(Error::denied(format!(
            "the caller doesn't bind KMS key {name}"
        )));
    };
    if operation.access() > access {
        return Err(Error::denied(format!(
            "the caller binds KMS key {name} only to encrypt, so it can't {}",
            operation.name()
        )));
    }

    let operation = Valid::create(operation.clone())?;
    let scope = Scope::Project(caller.instance.project);
    Ok(store.use_kms_key(keyring, scope, name.as_str(), &operation)?)
}

// Where the instance's request to a durable of a class its spec lists goes.
// A sandbox that is up is reached without a write; one that isn't starts.
fn durable(
    root: &StateRoot,
    store: &mut ControllerStore,
    instance: &Instance,
    class: &Name,
    key: &str,
    now: UnixMillis,
) -> Result<Reach> {
    if !instance.spec.durables.contains(class) {
        return Err(Error::denied(format!(
            "the instance's spec does not list durable class {class}"
        )));
    }

    DURABLE_KEY.validate(key)?;
    let found = store.find_durable_class(class.as_str())?;
    if found.spec.is_script() {
        return Ok(Reach::Script { class: found.id });
    }

    let candidates = placement_candidates(root, store)?;
    let inspection = store.reach_durable(class.as_str(), key, now, &candidates)?;
    match &inspection.instance {
        Some(sandbox) if inspection.ready() => Ok(Reach::Sandbox {
            node: sandbox.worker,
            call: SandboxCall {
                class: found.id,
                key: key.to_owned(),
                generation: inspection.durable.generation,
            },
        }),
        _ => Ok(Reach::Starting {
            blocked: inspection.durable.blocked,
        }),
    }
}

// The bucket that the caller binds as `name`, which must allow `access`.
fn bound(
    store: &ControllerStore,
    caller: &Caller<'_>,
    name: &Name,
    access: Access,
) -> Result<Bucket> {
    let Some((allowed, bucket)) = caller.bucket(name) else {
        return Err(Error::denied(format!(
            "the caller doesn't bind bucket {name}"
        )));
    };
    if access > allowed {
        return Err(Error::denied(format!(
            "the caller binds bucket {name} only to read"
        )));
    }

    Ok(match bucket {
        Some(id) => store.find_bucket(id)?,
        None => store.find_bucket(name.as_str())?,
    })
}

fn buckets(store: &ControllerStore, caller: &Caller<'_>) -> Result<Vec<Bucket>> {
    let names: BTreeSet<&Name> = if let Some((_, spec)) = &caller.script {
        spec.buckets.values().collect()
    } else {
        let bindings = &caller.instance.spec.buckets;
        bindings.iter().map(|binding| &binding.name).collect()
    };
    names
        .into_iter()
        .map(|name| bound(store, caller, name, Access::Read))
        .collect()
}

// Admits a transfer of an object's bytes, and vouches for it to the workers
// that hold them.
fn admit_blob(
    store: &ControllerStore,
    caller: &Caller<'_>,
    bucket: &Bucket,
    admission: &BlobAdmission,
    now: UnixMillis,
) -> Result<Admitted> {
    let (project, worker) = (bucket.project, caller.instance.worker);
    let (most, holders, access) = match admission {
        BlobAdmission::Read { digest } => {
            if !store.bucket_has_blob(bucket.id, digest)? {
                return Err(Error::not_found(format!(
                    "no object of bucket {} holds blob {digest}",
                    bucket.name
                )));
            }

            let access = BlobAccess::Read {
                digest: digest.clone(),
            };
            (0, store.blob_sources(project, digest)?, access)
        }
        BlobAdmission::Upload { upload, bytes } => {
            let (_, most) = store.admit_bucket_object(bucket.id, None, *bytes)?;
            let holders = store.blob_holders(project, None, Some(worker), HOLDERS)?;
            let upload = *upload;
            (most, holders, BlobAccess::Upload { upload, most })
        }
        BlobAdmission::Write {
            digest,
            bytes,
            holders,
        } => {
            if holders.len() > HOLDERS {
                return Err(Error::invalid(format!(
                    "at most {HOLDERS} workers hold a blob"
                )));
            }

            let (_, most) = store.admit_bucket_object(bucket.id, Some(digest), Some(*bytes))?;
            let access = BlobAccess::Write {
                digest: digest.clone(),
                bytes: *bytes,
            };
            (most, holders.clone(), access)
        }
    };
    // Holders copy a blob that is written from each other.
    let mut bearers = vec![worker];
    if matches!(access, BlobAccess::Write { .. }) {
        bearers.extend(holders.iter().filter(|holder| **holder != worker));
    }

    Ok(Admitted {
        project,
        most,
        holders,
        voucher: blobs::vouch(store, project, access, bearers, now)?,
    })
}

fn bucket_operation(
    store: &mut ControllerStore,
    caller: &Caller<'_>,
    name: &Name,
    operation: &BucketOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    let bucket = bound(store, caller, name, operation.access())?;
    Ok(match operation {
        BucketOperation::Admit(admission) => {
            GuestReply::Admitted(admit_blob(store, caller, &bucket, admission, now)?)
        }
        BucketOperation::Put {
            request,
            write,
            holders,
        } => {
            let write = Valid::create(write.clone())?;
            GuestReply::Object(Box::new(
                store.put_object(bucket.id, write, holders, *request, now)?,
            ))
        }
        BucketOperation::Copy { request, copy } => {
            bound(store, caller, &copy.source_bucket, Access::Read)?;
            let copy = Valid::create(copy.clone())?;
            GuestReply::Object(Box::new(store.copy_object(bucket.id, copy, *request, now)?))
        }
        BucketOperation::Head { key } => {
            GuestReply::Object(Box::new(store.find_object(bucket.id, key)?))
        }
        BucketOperation::Read { key } => {
            let object = store.find_object(bucket.id, key)?;
            let admission = BlobAdmission::Read {
                digest: object.digest.clone(),
            };
            let admitted = admit_blob(store, caller, &bucket, &admission, now)?;
            GuestReply::ReadableObject(Box::new(ReadableObject { object, admitted }))
        }
        BucketOperation::Delete { key, conditions } => GuestReply::Deleted(
            store
                .delete_object(bucket.id, key, conditions)?
                .map(Box::new),
        ),
        BucketOperation::DeleteMany { objects, after } => {
            if let Some(dropped) = after {
                let ledger = store.find_ledger(dropped.ledger.as_str())?;
                caller.appends_to(ledger.id)?;
            }

            GuestReply::Deletion(store.delete_objects(bucket.id, objects, after.as_ref())?)
        }
        BucketOperation::List { query } => {
            let query = Valid::create(query.clone())?;
            GuestReply::Listing(store.list_objects(bucket.id, &query)?)
        }
    })
}

pub(crate) async fn decide_waiting<E, F, D>(
    commits: &Commits,
    call: &GuestCall,
    mut decide: D,
) -> Result<GuestReply, E>
where
    D: FnMut() -> F,
    F: Future<Output = Result<GuestReply, E>>,
{
    let deadline = Instant::now() + call.operation.wait();
    // The function of the sandbox that asks for a call, once a reply named it.
    let mut asked = None;
    loop {
        // Subscribe first, so a commit between the read and the wait still wakes it.
        let mut changed = match call.operation {
            // An issued credential wakes the secrets' waiters too.
            GuestOperation::Secrets(_) | GuestOperation::Credentials(_) => commits.secrets(),
            GuestOperation::Function(
                FunctionOperation::Answers { function, .. }
                | FunctionOperation::Stream { function, .. },
            ) => commits.calls(function),
            GuestOperation::Function(FunctionOperation::Next { .. }) => match asked {
                Some(function) => commits.calls(function),
                None => commits.changes(),
            },
            // Any commit may add an event, change which backends are ready or
            // which shards a replica should have, or change an object of a kind.
            GuestOperation::Events(_)
            | GuestOperation::Service { .. }
            | GuestOperation::Shards { .. }
            | GuestOperation::Kind(KindOperation::Work { .. }) => commits.changes(),
            _ => return decide().await,
        };
        let reply = decide().await?;
        if let (
            GuestReply::Next {
                function,
                next: Next::Wait,
            },
            None,
        ) = (&reply, asked)
        {
            asked = Some(*function);
            continue;
        }

        let unchanged = match &reply {
            GuestReply::Next { next, .. } => matches!(next, Next::Wait),
            GuestReply::Answers(answers) => answers.is_empty(),
            GuestReply::Stream(page) => page.ended.is_none(),
            GuestReply::Secrets(secrets) => secrets.values.is_empty(),
            GuestReply::Credentials(credentials) => credentials.pending.is_some(),
            GuestReply::Events(page) => page.events.is_empty(),
            GuestReply::Work(work) => work.held && work.objects.is_empty() && !work.more,
            GuestReply::Service(view) => match &call.operation {
                GuestOperation::Service { after, .. } => after.as_ref() == Some(&view.version),
                _ => false,
            },
            GuestReply::AssignedShards(list) => match &call.operation {
                GuestOperation::Shards { after, .. } => after.as_ref() == Some(&list.version),
                _ => false,
            },
            _ => false,
        };
        if !unchanged || Instant::now() >= deadline {
            return Ok(reply);
        }

        let _ = time::timeout_at(deadline, changed.changed()).await;
    }
}

// Decides a guest call on the leader through `decide`, then opens the
// attachment a child exec reply names on this host.
pub async fn answer<F, D>(
    commits: &Commits,
    broker: &Arc<attachment::Broker>,
    call: &GuestCall,
    decide: D,
) -> Result<GuestReply>
where
    D: FnMut() -> F,
    F: Future<Output = Result<GuestReply>>,
{
    match decide_waiting(commits, call, decide).await? {
        GuestReply::Attach(attachment) => children::attach(*attachment, broker).await,
        reply => Ok(reply),
    }
}

fn function(
    root: &StateRoot,
    store: &mut ControllerStore,
    caller: &Caller<'_>,
    operation: &FunctionOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    let instance = caller.instance;
    Ok(match operation {
        FunctionOperation::Next {
            holding,
            output_from,
            ..
        } => GuestReply::Next {
            function: store.find_owning_runner(instance.id)?.function,
            next: functions::next(root, store, instance, holding, *output_from, now)?,
        },
        FunctionOperation::Report(report) => {
            functions::report(root, store, instance, report.clone(), now)?;
            GuestReply::Done
        }
        FunctionOperation::SetUpFailed { error } => {
            functions::set_up_failed(store, instance, error, now)?;
            GuestReply::Done
        }
        FunctionOperation::Submit { function, request } => {
            let function = callable(store, caller, function.as_str())?;
            GuestReply::Submitted(functions::submit(
                root,
                store,
                function,
                request.clone(),
                now,
            )?)
        }
        FunctionOperation::Answers { function, request } => {
            let function = callable(store, caller, *function)?;
            GuestReply::Answers(functions::answers(
                root,
                store,
                function,
                request,
                &Readable::From(instance.project),
                now,
            )?)
        }
        FunctionOperation::Stream { function, request } => {
            let function = callable(store, caller, *function)?;
            let readable = Readable::From(instance.project);
            match functions::follow(root, store, function, request, &readable, now)? {
                Step::Page(page) => GuestReply::Stream(page),
                Step::Worker(place) => children::call_stream(root, store, place, request, now)?,
            }
        }
        FunctionOperation::KeepPart { function, part } => {
            match function {
                Some(function) => {
                    callable(store, caller, function.as_str())?;
                }
                None => {
                    store.find_owning_runner(instance.id)?;
                }
            }
            GuestReply::KeptPart(payload::keep_part(root, part)?)
        }
        FunctionOperation::ResultPart { function, request } => {
            let function = callable(store, caller, *function)?;
            let readable = Readable::From(instance.project);
            let part = functions::result_part(root, store, function, request, &readable)?;
            GuestReply::Part(part)
        }
        FunctionOperation::InputPart(request) => {
            GuestReply::Part(functions::input_part(root, store, instance, request)?)
        }
        FunctionOperation::Cancel { function, request } => {
            let function = callable(store, caller, *function)?;
            request.validate()?;
            store.cancel_calls(
                function,
                &request.calls,
                &Readable::From(instance.project),
                now,
            )?;
            GuestReply::Done
        }
        FunctionOperation::Step { call, name } => {
            GuestReply::Step(functions::step(root, store, instance, *call, name)?)
        }
        FunctionOperation::RecordStep { call, name, value } => {
            functions::record_step(root, store, instance, *call, name, value.clone())?;
            GuestReply::Done
        }
        FunctionOperation::Sleep {
            call,
            name,
            request,
        } => GuestReply::Slept(functions::sleep(
            store, instance, *call, name, request, now,
        )?),
        FunctionOperation::Receive {
            call,
            name,
            request,
        } => GuestReply::Receipt(functions::receive(
            root, store, instance, *call, name, request, now,
        )?),
        FunctionOperation::Send { function, request } => {
            let function = callable(store, caller, *function)?;
            functions::send(
                root,
                store,
                function,
                request.clone(),
                &Readable::From(instance.project),
                now,
            )?;
            GuestReply::Done
        }
    })
}

// A guest calls only the functions that its spec names, and a script only
// those it binds.
fn callable(
    store: &ControllerStore,
    caller: &Caller<'_>,
    target: impl Into<Target<FunctionId>>,
) -> Result<FunctionId> {
    let refused = || match caller.script {
        Some((ref script, _)) => {
            Error::denied(format!("script {} doesn't bind that function", script.name))
        }
        None => Error::denied("this instance's launch doesn't let it call that function"),
    };
    let target = target.into();
    if let Target::Name(name) = &target
        && !caller.calls(name.as_str())
    {
        return Err(refused());
    }

    let function = store.find_callable_function(target)?;
    if !caller.calls(function.name.as_str()) {
        return Err(refused());
    }
    Ok(function.id)
}

fn script(
    store: &mut ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    operation: &ScriptOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    // A script host gets every script of its project with its secrets, so
    // no other instance may ask.
    if !store.is_script_host(instance.id)? {
        return Err(Error::denied("only a script host loads scripts"));
    }

    Ok(match operation {
        ScriptOperation::List => GuestReply::Scripts(store.script_host_view(instance.attempt)?),
        ScriptOperation::Load { version } => GuestReply::ScriptVersion(Box::new(
            store.load_script_version(keyring, version.clone())?,
        )),
        ScriptOperation::Validated {
            version,
            validation,
        } => {
            store.observe_script_version(version.clone(), validation.error.clone(), now)?;
            GuestReply::Done
        }
        ScriptOperation::Claim { script, claim } => GuestReply::Claimed(Claimed {
            claimed: store.claim_script_cron(script, claim, now)?,
        }),
        ScriptOperation::Meters { report } => {
            store.report_script_meters(instance.attempt, report, now)?;
            GuestReply::Done
        }
        ScriptOperation::Events { script, claim } => GuestReply::EventLease(
            store.claim_script_events(script, instance.attempt, claim, now)?,
        ),
        ScriptOperation::Caller { script } => GuestReply::Script(store.acting_script(script)?.0.id),
    })
}

fn kind(
    store: &mut ControllerStore,
    caller: &Caller<'_>,
    operation: &KindOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    let workload;
    let reconciler = if let Some((script, _)) = &caller.script {
        Reconciler::Script(&script.name)
    } else {
        workload = store.acting_workload(caller.instance)?;
        Reconciler::Workload(&workload.name)
    };
    let kind = store.reconciled_kind(reconciler, operation.kind())?;
    Ok(match operation {
        KindOperation::Work { claim, .. } => {
            GuestReply::Work(store.kind_work(kind.id, caller.instance.attempt, claim, now)?)
        }
        KindOperation::Status { object, status, .. } => {
            GuestReply::CustomObject(Box::new(store.put_custom_object_status(
                kind.id,
                *object,
                Valid::create(status.clone())?,
                now,
            )?))
        }
        KindOperation::Finalizer {
            object, finalizer, ..
        } => GuestReply::CustomObject(Box::new(
            store.put_custom_object_finalizer(kind.id, *object, finalizer, now)?,
        )),
    })
}

// The events of the instance's own project, narrowed to the kinds its spec,
// or the acting script, declares; a guest that declares none reads none. A
// script with `events_below` reads the projects below too, of the kinds its
// roles in its own project let it read.
fn events(
    store: &ControllerStore,
    caller: &Caller<'_>,
    query: &event::Query,
    now: UnixMillis,
) -> Result<event::Page> {
    let declared = caller.events();
    if declared.is_empty() {
        return Err(Error::denied("this caller declares no events to read"));
    }

    let project = caller.instance.project;
    let below = match &caller.script {
        Some((script, spec)) if spec.events_below => Some(Subject::Script { id: script.id }),
        _ => None,
    };
    let mut kinds = Vec::new();
    for kind in query.kinds()? {
        if !declared.contains(&kind) {
            continue;
        }

        if let Some(subject) = &below {
            let read = Action::new(kind.object_kind(), Verb::Read);
            let scope = Object::project(project);
            if !store.holds(Some(Holder::of(subject)), read, &scope, Some(project), now)? {
                continue;
            }
        }

        kinds.push(kind);
    }

    let filter = EventFilter {
        scope: if below.is_some() {
            Scope::Subtree(project)
        } else {
            Scope::Project(project)
        },
        after: query.after,
        kinds,
        name: query.name.clone(),
        limit: query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
    };
    Ok(store.list_events(&filter)?)
}
