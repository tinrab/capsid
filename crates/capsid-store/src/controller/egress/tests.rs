use std::fs;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_egress::access::{
    BrokerRoute, Destination, Limits, Operation, Permission, Permissions, Policy,
};
use capsid_host::StateRoot;
use capsid_model::{
    Egress, EgressId, EgressPolicy, InstanceSpec, Launch, NamedCreation, PolicyReference,
    PreparationId, RunSpec, SecretId, SecretReference,
    egress::CredentialHeader,
    run::RunSource,
    time::UnixMillis,
    workload::{AcquisitionState, Spec},
};

use crate::{controller::egress::*, testing, testing::new_instance};

fn policy(host: &str) -> Result<Definition> {
    Ok(Definition::Policy(Policy {
        brokers: Default::default(),
        permissions: Permissions::Only(vec![Permission {
            destination: Destination::authority(host, None)?.into(),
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

#[test]
fn test_replay_and_pinned_revisions_survive_updates_removal_and_name_reuse() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let create = RequestId::new();
    let first = store.put_egress(
        create,
        "agent",
        None,
        Valid::create(policy("example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    let second = store.put_egress(
        RequestId::new(),
        "agent",
        Some(first.reference),
        Valid::create(policy("api.example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    assert_eq!(first.reference.id, second.reference.id);
    assert_eq!(second.reference.revision.get(), 2);
    assert_eq!(
        store.put_egress(
            create,
            "agent",
            None,
            Valid::create(policy("example.com:443")?)?,
            UnixMillis::from_ms(1)
        )?,
        first
    );
    assert_eq!(store.get_named_egress("agent")?, Some(second.clone()));
    let remove = RequestId::new();
    assert_eq!(
        store.remove_egress(remove, second.reference, UnixMillis::from_ms(1))?,
        second
    );
    assert_eq!(store.get_named_egress("agent")?, None);
    let replacement = store.put_egress(
        RequestId::new(),
        "agent",
        None,
        Valid::create(policy("new.example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    assert_ne!(replacement.reference.id, first.reference.id);
    assert_eq!(
        store.remove_egress(remove, second.reference, UnixMillis::from_ms(1))?,
        second
    );
    assert_eq!(store.find_egress_revision(first.reference)?, first);
    assert_eq!(store.get_named_egress("agent")?, Some(replacement.clone()));
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_egress_revision(second.reference)?, second);
    drop(store);
    // Rebuild the projection from accepted history, not merely from SQLite WAL.
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.get_named_egress("agent")?, Some(replacement));
    assert_eq!(
        store.put_egress(
            create,
            "agent",
            None,
            Valid::create(policy("example.com:443")?)?,
            UnixMillis::from_ms(1)
        )?,
        first
    );
    assert_eq!(
        store.remove_egress(remove, second.reference, UnixMillis::from_ms(1))?,
        second
    );
    Ok(())
}

#[test]
fn test_broker_publication_requires_a_retained_secret_and_pins_its_revision() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let key = testing::keyring(&mut store)?;
    let Definition::Policy(policy) = policy("api.example.com:443")? else {
        unreachable!()
    };
    let mut route = BrokerRoute {
        upstream: Destination::authority("api.example.com:443", None)?,
        methods: vec!["POST".into()],
        paths: vec!["/v1/messages".into()],
        secret: SecretReference {
            id: SecretId::new(),
            revision: NonZeroU64::MIN,
        },
        credential_header: CredentialHeader::Authorization,
        credential_prefix: None,
        request_headers: Vec::new(),
        response_headers: Vec::new(),
        limits: policy.limits,
    };
    let request = RequestId::new();
    assert!(
        store
            .put_egress(
                request,
                "api",
                None,
                Valid::create(Definition::Broker(route.clone()))?,
                UnixMillis::from_ms(1)
            )
            .is_err()
    );
    let first = store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        None,
        b"first-value",
        UnixMillis::now(),
    )?;
    route.secret = first.reference;
    let published = store.put_egress(
        request,
        "api",
        None,
        Valid::create(Definition::Broker(route))?,
        UnixMillis::from_ms(1),
    )?;
    store.put_secret(
        RequestId::new(),
        &key,
        "provider",
        Some(first.reference),
        b"second-value",
        UnixMillis::now(),
    )?;
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    assert_eq!(store.find_egress_revision(published.reference)?, published);
    let json = serde_json::to_string(&published)?;
    assert!(!json.contains("first-value") && !json.contains("second-value"));
    Ok(())
}

#[test]
fn test_declarations_and_creation_keep_the_selected_revision_after_catalogue_changes() -> Result {
    let mut store = testing::store()?;
    let first = store.put_egress(
        RequestId::new(),
        "agent-policy",
        None,
        Valid::create(policy("example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    let selection = EgressPolicy::Restricted(first.reference);
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"agent", "image":"fixture", "resources":capsid_model::Resources::default(),
        "egress":selection
    }))?;
    let request = RequestId::new();
    let source = RunSource::Preparation {
        preparation: PreparationId::new(),
    };
    store.begin_run(request, run.clone(), source.clone(), UnixMillis::now())?;
    let declaration: Spec = serde_json::from_value(serde_json::json!({
        "name":"service", "kind":"service", "image":"fixture", "egress":selection
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(declaration.clone())?,
        UnixMillis::now(),
    )?;
    let second = store.put_egress(
        RequestId::new(),
        "agent-policy",
        Some(first.reference),
        Valid::create(policy("other.example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    store.remove_egress(RequestId::new(), second.reference, UnixMillis::from_ms(1))?;
    store.put_egress(
        RequestId::new(),
        "agent-policy",
        None,
        Valid::create(policy("replacement.example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    assert_eq!(
        store
            .begin_run(request, run.clone(), source, UnixMillis::now())?
            .run
            .launch
            .egress,
        selection.into()
    );
    assert_eq!(
        store
            .find_workload_revision(workload.revision)?
            .spec
            .launch
            .egress,
        selection.into()
    );
    let reapplied = store.deploy_workload(
        RequestId::new(),
        Valid::create(declaration.clone())?,
        UnixMillis::now(),
    )?;
    assert_eq!(reapplied.revision, workload.revision);
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: selection,
        ..testing::spec("agent")
    };
    let input = NamedCreation {
        run,
        manifest: capsid_protocol::ContentDigest::read(b"fixed manifest".as_slice())?,
    };
    let created = store.create_instance(new_instance(request, spec.clone()).run(input.clone()))?;
    assert_eq!(created.instance.spec.egress, selection);
    assert_eq!(
        store
            .create_instance(new_instance(request, spec.clone()).run(input))?
            .instance
            .id,
        created.instance.id
    );
    let acquisition = store.request_revision_source(workload.revision)?;
    let state = AcquisitionState::Ready {
        manifest: capsid_protocol::ContentDigest::read(b"fixed manifest".as_slice())?,
        resolved: Box::new(spec),
    };
    store.observe_revision_source(&acquisition, state)?;
    let mut next = declaration;
    next.template.launch.egress = Egress::Restricted(second.reference);
    let updated =
        store.deploy_workload(RequestId::new(), Valid::create(next)?, UnixMillis::now())?;
    assert_ne!(updated.revision, workload.revision);
    let rolled = store.rollback_workload(
        "service",
        RequestId::new(),
        workload.revision,
        UnixMillis::now(),
    )?;
    assert_eq!(rolled.revision, workload.revision);
    assert_eq!(
        store
            .find_workload_revision(rolled.revision)?
            .spec
            .launch
            .egress,
        selection.into()
    );
    Ok(())
}

#[test]
fn test_missing_or_wrong_kind_policies_cannot_reserve_run_or_workload_intent() -> Result {
    let mut store = testing::store()?;
    let selected = PolicyReference {
        id: EgressId::new(),
        revision: NonZeroU64::MIN,
    };
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"agent", "image":"fixture", "resources":capsid_model::Resources::default(),
        "egress":EgressPolicy::Restricted(selected)
    }))?;
    let request = RequestId::new();
    assert!(
        store
            .begin_run(
                request,
                run,
                RunSource::Preparation {
                    preparation: PreparationId::new()
                },
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(store.get_run_intent(request)?.is_none());
    let declaration: Spec = serde_json::from_value(serde_json::json!({
        "name":"service", "kind":"service", "image":"fixture", "egress":EgressPolicy::Restricted(selected)
    }))?;
    assert!(
        store
            .deploy_workload(
                RequestId::new(),
                Valid::create(declaration)?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.list_workloads()?, []);
    let existing = store.put_egress(
        RequestId::new(),
        "valid",
        None,
        Valid::create(policy("example.com:443")?)?,
        UnixMillis::from_ms(1),
    )?;
    let mut linked = policy("example.com:443")?;
    let Definition::Policy(ref mut spec) = linked else {
        unreachable!()
    };
    spec.brokers.insert("api".into(), existing.reference);
    assert!(
        store
            .put_egress(
                RequestId::new(),
                "invalid",
                None,
                Valid::create(linked)?,
                UnixMillis::from_ms(1)
            )
            .is_err()
    );
    assert!(store.get_named_egress("invalid")?.is_none());
    Ok(())
}

#[test]
fn test_a_launch_uses_the_secrets_of_its_brokers_until_it_ends() -> Result {
    let (mut store, key, project) = testing::keyed_project()?;
    let mut launch = Launch::new("fixture".to_owned());
    launch.egress = serde_json::from_value(serde_json::json!({"allow": {
        "hosts": ["pypi.org"], "brokers": {"model": "provider@api.example.com"}
    }}))?;
    // The secret of another project is as good as none.
    let put = |store: &mut ControllerStore| {
        store.put_secret(
            RequestId::new(),
            &key,
            "provider",
            None,
            b"value",
            UnixMillis::now(),
        )
    };
    let other = testing::project(&mut store, "other")?;
    store.set_scope(Scope::Project(other));
    put(&mut store)?;
    store.set_scope(Scope::Project(project));
    assert!(store.resolve_launch(&mut launch.clone()).is_err());
    put(&mut store)?;

    let [mut first, mut equal, mut later] = [launch.clone(), launch.clone(), launch];
    store.resolve_launch(&mut first)?;
    store.resolve_launch(&mut equal)?;
    assert_eq!(first.egress, equal.egress);
    assert_eq!(store.page_egress(None)?.records, []);

    store.remove_secret("provider")?;
    put(&mut store)?;
    store.resolve_launch(&mut later)?;
    assert_ne!(first.egress, later.egress);
    store.begin_run(
        RequestId::new(),
        RunSpec::new("agent".parse()?, later),
        RunSource::Preparation {
            preparation: PreparationId::new(),
        },
        UnixMillis::now(),
    )?;
    assert!(store.remove_secret("provider").is_err());
    Ok(())
}
