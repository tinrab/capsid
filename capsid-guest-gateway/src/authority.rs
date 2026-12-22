use std::{collections::BTreeSet, future::Future, sync::Arc};

use capsid_artifact::payload;
use capsid_attachment as attachment;
use capsid_authority::Commits;
use capsid_cluster_registry::placement::placement_candidates;
use capsid_database::target::Target;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    DURABLE_KEY, DesiredState, FunctionId, Instance, LedgerId, Name, NodeId, Valid, Validate as _,
    access::{Action, Object, Subject, Verb},
    bucket::{Access, Bucket},
    ca::{self, CertificateKind},
    durable::SandboxCall,
    event::{self, DEFAULT_LIMIT, MAX_LIMIT},
    function::Next,
    kind::Reconciler,
    kms, ledger,
    script::{self, Claimed, Script},
    time::UnixMillis,
};
use capsid_protocol::{
    identity::{CertificateRequest, IssueRequest, TokenRequest},
    network::PROXY_ADDRESS,
};
use capsid_store::{ControllerStore, EventFilter, Holder, Parent, Readable, Scope};
use capsid_workload::functions::{self, Step};
use tokio::time::{self, Instant};

use crate::{
    Broker, BucketOperation, CaOperation, FunctionOperation, GuestCall, GuestOperation, GuestReply,
    KindOperation, Reach, ScriptOperation, children,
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
    // records its calls name resolve there. Guest calls arrive unscoped, and
    // the worker's dispatch reuses the store, so the scope is put back.
    let previous = store.scope();
    store.set_scope(Scope::Project(instance.project));
    let reply = acting(store, &instance, call.script.as_deref())
        .and_then(|caller| dispatch(root, store, keyring, &caller, &call.operation, now));
    store.set_scope(previous);
    reply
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

    // What the caller may do with the authority `name`; a script may bind one
    // authority under several names.
    fn ca(&self, name: &Name) -> Option<ca::Access> {
        match &self.script {
            Some((_, spec)) => spec
                .ca
                .values()
                .find(|binding| binding.name == *name)
                .map(|binding| binding.access),
            None => self
                .instance
                .spec
                .ca
                .iter()
                .find(|binding| binding.name == *name)
                .map(|binding| binding.access),
        }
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
        match &self.script {
            Some((_, spec)) => spec
                .kms
                .values()
                .find(|binding| binding.name == *name)
                .map(|binding| binding.access),
            None => self
                .instance
                .spec
                .kms
                .iter()
                .find(|binding| binding.name == *name)
                .map(|binding| binding.access),
        }
    }

    fn script_ledger(&self, name: &str) -> Result<ledger::Binding> {
        let Some((script, spec)) = &self.script else {
            return Err(Error::denied(
                "only a script binds ledgers by its own names",
            ));
        };
        spec.ledgers.get(name).cloned().ok_or_else(|| {
            Error::not_found(format!("script {} binds no ledger {name}", script.name))
        })
    }

    // Refuses unless the caller binds `ledger` to append.
    fn appends_to(&self, ledger: LedgerId) -> Result<()> {
        let bindings: Vec<&ledger::Binding> = match &self.script {
            Some((_, spec)) => spec.ledgers.values().collect(),
            None => self.instance.spec.ledgers.iter().collect(),
        };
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
    match operation {
        GuestOperation::Child(operation) => {
            children::execute(root, store, caller.parent(), operation, now)
        }
        GuestOperation::Function(operation) => function(root, store, caller, operation, now),
        GuestOperation::Brokers => brokers(store, instance, now).map(GuestReply::Brokers),
        GuestOperation::Script(operation) => script(store, keyring, instance, operation, now),
        GuestOperation::Workload => store
            .acting_workload(instance)
            .map(|workload| GuestReply::Workload(workload.id))
            .map_err(Error::from),
        GuestOperation::Kind(operation) => kind(store, caller, operation, now),
        GuestOperation::Token(request) => token(store, keyring, instance, request, now),
        GuestOperation::Certificate(request) => certificate(store, keyring, instance, request, now),
        GuestOperation::Secrets(request) => store
            .deliver_secrets(keyring, instance, request)
            .map(GuestReply::Secrets)
            .map_err(Error::from),
        GuestOperation::Credentials(_) => store
            .deliver_credentials(keyring, instance, now)
            .map(GuestReply::Credentials)
            .map_err(Error::from),
        GuestOperation::Events(query) => events(store, caller, query, now).map(GuestReply::Events),
        GuestOperation::Service { name, .. } => store
            .private_service_view(instance.id, name)
            .map(GuestReply::Service)
            .map_err(Error::from),
        GuestOperation::Durable { class, key } => {
            durable(root, store, instance, class, key, now).map(GuestReply::Durable)
        }
        GuestOperation::Buckets => buckets(store, instance).map(GuestReply::Buckets),
        GuestOperation::Bucket { bucket, operation } => {
            bucket_operation(store, instance, bucket, operation, now)
        }
        GuestOperation::Ca { name, operation } => ca(store, keyring, caller, name, operation, now),
        GuestOperation::Kms { name, operation } => {
            kms(store, keyring, caller, name, operation).map(GuestReply::Kms)
        }
        GuestOperation::AnswerStop => store
            .answer_handover(instance.id, instance.attempt)
            .map(GuestReply::Handover)
            .map_err(Into::into),
        GuestOperation::ScriptLedger { name } => caller.script_ledger(name).map(GuestReply::Ledger),
        GuestOperation::KeepSnapshotObjects {
            ledger,
            index,
            objects,
        } => {
            caller.appends_to(*ledger)?;
            store.keep_snapshot_objects(*ledger, *index, objects, now)?;
            Ok(GuestReply::Done)
        }
        GuestOperation::CheckpointKey(checkpoint) => Ok(GuestReply::Key(
            store
                .checkpoint_key(keyring, instance.attempt, *checkpoint)?
                .expose()
                .to_vec(),
        )),
        GuestOperation::VolumeKey(volume) => Ok(GuestReply::Key(
            store
                .volume_key(keyring, instance.worker, instance.id, *volume)?
                .expose()
                .to_vec(),
        )),
    }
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
    Ok(store.use_kms_key(keyring, caller.instance.project, name.as_str(), &operation)?)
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

// The bucket that the instance's spec binds as `name`, which must allow
// `access`.
fn bound(
    store: &ControllerStore,
    instance: &Instance,
    name: &Name,
    access: Access,
) -> Result<Bucket> {
    let Some(binding) = instance
        .spec
        .buckets
        .iter()
        .find(|binding| binding.name == *name)
    else {
        // A script host uses the buckets that its project's scripts bind.
        if store.is_script_host(instance.id)?
            && store.script_binds_bucket(instance.project, name)?
        {
            return Ok(store.find_bucket(name.as_str())?);
        }

        return Err(Error::denied(format!(
            "this instance's launch doesn't bind bucket {name}"
        )));
    };
    if access > binding.access {
        return Err(Error::denied(format!(
            "this instance's launch binds bucket {name} only to read"
        )));
    }

    Ok(match binding.bucket {
        Some(id) => store.find_bucket(id)?,
        None => store.find_bucket(name.as_str())?,
    })
}

fn buckets(store: &ControllerStore, instance: &Instance) -> Result<Vec<Bucket>> {
    instance
        .spec
        .buckets
        .iter()
        .map(|binding| bound(store, instance, &binding.name, Access::Read))
        .collect()
}

fn bucket_operation(
    store: &mut ControllerStore,
    instance: &Instance,
    name: &Name,
    operation: &BucketOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    let bucket = bound(store, instance, name, operation.access())?;
    Ok(match operation {
        BucketOperation::Admit {
            access: Access::Read,
            digest,
            ..
        } => {
            let digest = digest
                .as_ref()
                .ok_or_else(|| Error::invalid("a read of an object names its blob"))?;
            if !store.bucket_has_blob(bucket.id, digest)? {
                return Err(Error::not_found(format!(
                    "no object of bucket {name} holds blob {digest}"
                )));
            }
            GuestReply::Admitted {
                project: bucket.project,
                most: 0,
                holders: store.blob_sources(bucket.project, digest)?,
            }
        }
        BucketOperation::Admit { digest, bytes, .. } => {
            let (_, most) = store.admit_bucket_object(bucket.id, digest.as_ref(), *bytes)?;
            GuestReply::Admitted {
                project: bucket.project,
                most,
                holders: store.blob_holders(
                    bucket.project,
                    digest.as_ref(),
                    Some(instance.worker),
                )?,
            }
        }
        BucketOperation::Put {
            request,
            write,
            holders,
        } => GuestReply::Object(Box::new(
            store.put_object(bucket.id, write, holders, *request, now)?,
        )),
        BucketOperation::Copy { request, copy } => {
            bound(store, instance, &copy.source_bucket, Access::Read)?;
            GuestReply::Object(Box::new(store.copy_object(bucket.id, copy, *request, now)?))
        }
        BucketOperation::Head { key } => {
            GuestReply::Object(Box::new(store.find_object(bucket.id, key)?))
        }
        BucketOperation::Delete { key, conditions } => GuestReply::Deleted(
            store
                .delete_object(bucket.id, key, conditions)?
                .map(Box::new),
        ),
        BucketOperation::List { query } => {
            GuestReply::Listing(store.list_objects(bucket.id, query)?)
        }
    })
}

pub async fn decide_waiting<E, F, D>(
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
            // Any commit may add an event, change which backends are ready,
            // or change an object of a kind.
            GuestOperation::Events(_)
            | GuestOperation::Service { .. }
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
        Reconciler::Script(script.name.as_str())
    } else {
        workload = store.acting_workload(caller.instance)?;
        Reconciler::Workload(&workload.name)
    };
    let kind = store.reconciled_kind(reconciler, operation.kind())?;
    Ok(match operation {
        KindOperation::Work { claim, .. } => {
            GuestReply::Work(store.kind_work(kind.id, caller.instance.attempt, claim, now)?)
        }
        KindOperation::Status { object, status, .. } => GuestReply::CustomObject(Box::new(
            store.put_custom_object_status(kind.id, *object, status, now)?,
        )),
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

fn brokers(store: &ControllerStore, instance: &Instance, now: UnixMillis) -> Result<Vec<Broker>> {
    if instance.spec.egress.policy().is_none() {
        return Ok(Vec::new());
    }

    let grant = store
        .get_attempt_egress_grant(instance.attempt)?
        .ok_or_else(|| Error::conflict("this attempt has no network grant yet"))?;
    let inspection = store.inspect_egress_grant(grant.id, now)?;
    Ok(inspection
        .brokers
        .into_iter()
        .map(|(name, broker)| Broker {
            url: format!("http://{PROXY_ADDRESS}/broker/{name}"),
            name,
            upstream: broker.route.upstream,
            methods: broker.route.methods,
            paths: broker.route.paths,
            usage: broker.usage,
            remaining: broker.remaining,
        })
        .collect())
}

// Credentials name the calling attempt; their keys are sealed under the
// keyring.
fn token(
    store: &ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    request: &TokenRequest,
    now: UnixMillis,
) -> Result<GuestReply> {
    let root = keyring.root()?;
    Ok(GuestReply::Token(
        store.issue_identity_token(&root, instance, request, now)?,
    ))
}

fn certificate(
    store: &ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    request: &CertificateRequest,
    now: UnixMillis,
) -> Result<GuestReply> {
    let root = keyring.root()?;
    Ok(GuestReply::Certificate(Box::new(
        store.issue_identity_certificate(&root, instance, request, now)?,
    )))
}
