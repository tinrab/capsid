use capsid_core::{Category, testing::Result};
use capsid_model::{
    Name, RequestId, ScriptId, TokenId,
    access::{Action, MEMBER, Object, ObjectKind, Principal, Relationship, Subject, Verb},
    kind::{Owned, Reconciler},
    project::CreateRequest,
    testing::valid_name,
};
use serde_json::json;

use super::*;
use crate::{controller::Holder, testing};

fn project(store: &mut ControllerStore, path: &str) -> Result<ProjectId> {
    Ok(store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: path.into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            UnixMillis::now(),
        )?
        .id)
}

// A script row, which is all that declaring a kind looks for.
fn script(store: &mut ControllerStore, project: ProjectId, name: &str) -> Result<ScriptId> {
    let id = ScriptId::new();
    let tx = store.connection.write()?;
    tx.execute(
        "INSERT INTO scripts (id, project, name, state, record) VALUES (?1, ?2, ?3, 'active', '{}')",
        params![id, project, name],
    )?;
    tx.commit()?;
    Ok(id)
}

fn unchecked_spec() -> KindSpec {
    KindSpec {
        script: Some(valid_name("operator")),
        workload: None,
        resync_every_ms: None,
        schema: json!({
            "type": "object",
            "required": ["version"],
            "properties": {"version": {"type": "string", "enum": ["16", "17"]}},
        }),
    }
}

fn spec() -> Result<Valid<KindSpec>> {
    Ok(Valid::create(unchecked_spec())?)
}

fn apply_at(version: &str, if_revision: Option<u64>) -> Result<Valid<ApplyObjectRequest>> {
    Ok(Valid::create(ApplyObjectRequest {
        request_id: RequestId::new(),
        spec: json!({"version": version}),
        if_revision,
    })?)
}

fn apply(version: &str) -> Result<Valid<ApplyObjectRequest>> {
    apply_at(version, None)
}

// A platform with a kind, and a tenant below it.
fn platform(store: &mut ControllerStore) -> Result<(ProjectId, ProjectId, Kind)> {
    let platform = project(store, "platform")?;
    let tenant = project(store, "platform/tenant")?;
    script(store, platform, "operator")?;
    store.set_scope(Scope::Project(platform));
    let kind = store.put_kind(&"postgres".parse()?, spec()?, UnixMillis::now())?;
    Ok((platform, tenant, kind))
}

#[test]
fn test_a_kind_is_used_below_and_declared_nowhere_else_on_its_path() -> Result {
    let mut store = testing::store()?;
    let (platform, tenant, _) = platform(&mut store)?;
    script(&mut store, tenant, "operator")?;
    store.set_scope(Scope::Project(tenant));
    assert_eq!(store.find_kind("postgres")?.project, platform);
    let Err(error) = store.put_kind(&"postgres".parse()?, spec()?, UnixMillis::now()) else {
        return Err("a tenant shadows the platform's kind".into());
    };
    assert!(error.category() == Category::Conflict, "{error}");

    let other = project(&mut store, "other")?;
    store.set_scope(Scope::Project(other));
    assert!(store.find_kind("postgres").is_err());
    Ok(())
}

#[test]
fn test_a_kind_needs_its_script_and_a_schema_that_compiles() -> Result {
    let mut store = testing::store()?;
    let platform = project(&mut store, "platform")?;
    store.set_scope(Scope::Project(platform));
    let Err(missing) = store.put_kind(&"postgres".parse()?, spec()?, UnixMillis::now()) else {
        return Err("no script".into());
    };
    assert!(missing.is_not_found(), "{missing}");

    script(&mut store, platform, "operator")?;
    let broken = KindSpec {
        schema: json!({"type": "nothing"}),
        ..unchecked_spec()
    };
    assert!(
        store
            .put_kind(
                &"postgres".parse()?,
                Valid::create(broken)?,
                UnixMillis::now()
            )
            .is_err()
    );
    let remote = KindSpec {
        schema: json!({"$ref": "https://schemas.example/postgres.json"}),
        ..unchecked_spec()
    };
    assert!(
        store
            .put_kind(
                &"postgres".parse()?,
                Valid::create(remote)?,
                UnixMillis::now()
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_an_object_matches_its_schema_and_counts_its_generations() -> Result {
    let mut store = testing::store()?;
    let (_, tenant, _) = platform(&mut store)?;
    store.set_scope(Scope::Project(tenant));
    let Err(error) = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("9")?,
        UnixMillis::now(),
    ) else {
        return Err("not in the schema".into());
    };
    assert!(error.to_string().contains("schema"), "{error}");

    let first = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    assert_eq!((first.generation, first.revision), (1, 1));
    let same = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    assert_eq!(same, first);
    let changed = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("17")?,
        UnixMillis::now(),
    )?;
    assert_eq!((changed.generation, changed.revision), (2, 2));

    let stale = apply_at("16", Some(1))?;
    let Err(error) =
        store.apply_custom_object("postgres", &valid_name("main"), stale, UnixMillis::now())
    else {
        return Err("someone wrote first".into());
    };
    assert!(error.category() == Category::Conflict, "{error}");
    assert_eq!(store.list_custom_objects("postgres")?.len(), 1);
    Ok(())
}

#[test]
fn test_a_finalizer_holds_a_removal_until_it_is_let_go_or_forced() -> Result {
    let mut store = testing::store()?;
    let (_, tenant, kind) = platform(&mut store)?;
    store.set_scope(Scope::Project(tenant));
    let object = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    let hold = |held| PutFinalizerRequest {
        name: valid_name("disks"),
        held,
    };
    store.put_custom_object_finalizer(kind.id, object.id, &hold(true), UnixMillis::now())?;

    let removing =
        store.remove_custom_object("postgres", "main", Finalizers::Await, UnixMillis::now())?;
    assert!(removing.removing_since.is_some());
    assert!(
        store
            .apply_custom_object(
                "postgres",
                &valid_name("main"),
                apply("17")?,
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.find_custom_object("postgres", "main")?.id, object.id);

    store.put_custom_object_finalizer(kind.id, object.id, &hold(false), UnixMillis::now())?;
    assert!(store.find_custom_object("postgres", "main").is_err());
    Ok(())
}

#[test]
fn test_reconcilers_take_turns_and_see_what_changed() -> Result {
    let mut store = testing::store()?;
    let (_, tenant, kind) = platform(&mut store)?;
    store.set_scope(Scope::Project(tenant));
    store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    store.apply_custom_object(
        "postgres",
        &valid_name("spare"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    let first = AttemptId::new();
    let second = AttemptId::new();
    let now = UnixMillis::now();

    let all = store.kind_work(kind.id, first, &WorkClaim::default(), now)?;
    assert!(all.held);
    assert_eq!(all.objects.len(), 2);
    let other = store.kind_work(kind.id, second, &WorkClaim::default(), now)?;
    assert!(!other.held);

    let changed = store.apply_custom_object("postgres", &valid_name("main"), apply("17")?, now)?;
    store.put_custom_object_status(
        kind.id,
        changed.id,
        Valid::create(PutStatusRequest {
            status: json!({"ready": true}),
            if_revision: None,
        })?,
        now,
    )?;
    let claim = WorkClaim {
        after: Some(all.next),
        ..WorkClaim::default()
    };
    let work = store.kind_work(kind.id, first, &claim, now)?;
    let names: Vec<&str> = work
        .objects
        .iter()
        .map(|object| object.name.as_str())
        .collect();
    assert_eq!(names, ["main"]);

    // The status the reconciler wrote asks for no look of its own.
    let quiet = store.kind_work(
        kind.id,
        first,
        &WorkClaim {
            after: Some(work.next),
            ..WorkClaim::default()
        },
        now,
    )?;
    assert_eq!(quiet.objects, [] as [CustomObject; 0]);

    let later = now.after(RECONCILE_LEASE_MS + 1);
    let taken = store.kind_work(kind.id, second, &WorkClaim::default(), later)?;
    assert!(taken.held);
    assert_eq!(taken.objects.len(), 2);
    Ok(())
}

#[test]
fn test_only_the_kinds_script_reconciles_it_and_a_fresh_lease_is_not_written_again() -> Result {
    let mut store = testing::store()?;
    let (platform, tenant, kind) = platform(&mut store)?;
    assert_eq!(
        store
            .reconciled_kind(Reconciler::Script(&valid_name("operator")), "postgres")?
            .id,
        kind.id
    );
    let other = store
        .reconciled_kind(Reconciler::Workload(&valid_name("operator")), "postgres")
        .err();
    assert_eq!(
        other.map(|error| error.category()),
        Some(Category::PermissionDenied)
    );

    // The kind's script reconciles it only from the kind's own project.
    store.set_scope(Scope::Project(tenant));
    let below = store
        .reconciled_kind(Reconciler::Script(&valid_name("operator")), "postgres")
        .err();
    assert_eq!(
        below.map(|error| error.category()),
        Some(Category::NotFound)
    );

    store.set_scope(Scope::Project(platform));
    let attempt = AttemptId::new();
    let now = UnixMillis::now();
    store.kind_work(kind.id, attempt, &WorkClaim::default(), now)?;
    let taken = store.find_kind(kind.id)?.delivery;
    store.kind_work(kind.id, attempt, &WorkClaim::default(), now.after(1_000))?;
    assert_eq!(store.find_kind(kind.id)?.delivery, taken);

    let half = now.after(RECONCILE_LEASE_MS / 2 + 1);
    store.kind_work(kind.id, attempt, &WorkClaim::default(), half)?;
    let renewed = store.find_kind(kind.id)?.delivery;
    assert_eq!(
        renewed.map(|delivery| delivery.held_until),
        Some(half.after(RECONCILE_LEASE_MS))
    );
    Ok(())
}

#[test]
fn test_a_kind_with_objects_stays_and_so_does_its_script() -> Result {
    let mut store = testing::store()?;
    let (platform, tenant, _) = platform(&mut store)?;
    store.set_scope(Scope::Project(tenant));
    store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    store.set_scope(Scope::Project(platform));
    assert!(store.remove_kind("postgres").is_err());
    assert_eq!(
        kinds_of_script(&store.connection, platform, "operator")?,
        BTreeSet::from(["postgres".to_owned()])
    );

    store.set_scope(Scope::Project(tenant));
    store.remove_custom_object("postgres", "main", Finalizers::Await, UnixMillis::now())?;
    store.set_scope(Scope::Project(platform));
    store.remove_kind("postgres")?;
    Ok(())
}

#[test]
fn test_a_grant_on_a_kind_reaches_its_objects_in_the_granting_project_and_below() -> Result {
    let mut store = testing::store()?;
    let (_, tenant, kind) = platform(&mut store)?;
    let other = project(&mut store, "platform/other")?;
    store.set_scope(Scope::Project(tenant));
    let mine = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;
    store.set_scope(Scope::Project(other));
    let theirs = store.apply_custom_object(
        "postgres",
        &valid_name("main"),
        apply("16")?,
        UnixMillis::now(),
    )?;

    let subject = Subject::Token { id: TokenId::new() };
    let on_kind = Object {
        kind: ObjectKind::Kind,
        id: kind.id.to_string(),
    };
    store.set_scope(Scope::Project(tenant));
    store.grant(
        RequestId::new(),
        &Relationship {
            object: on_kind,
            project: Some(tenant),
            object_name: Some("postgres".to_owned()),
            role: Name::built_in(MEMBER),
            subject: subject.clone(),
            subject_name: None,
            created_at: UnixMillis::now(),
            created_by: Principal::Root,
            expires_at: None,
        },
    )?;
    let write = Action::new(ObjectKind::Object, Verb::Write);
    let holds = |store: &ControllerStore, object: &CustomObject| {
        store.holds(
            Some(Holder::of(&subject)),
            write,
            &Object {
                kind: ObjectKind::Object,
                id: object.access_id(),
            },
            Some(object.project),
            UnixMillis::now(),
        )
    };
    assert!(holds(&store, &mine)?);
    assert!(!holds(&store, &theirs)?);
    Ok(())
}

#[test]
fn test_a_kinds_script_owns_records_below_its_kind_and_they_go_with_it() -> Result {
    let mut store = testing::store()?;
    let (platform, tenant, _) = platform(&mut store)?;
    let operator: ScriptId = records::one_row(
        &store.connection,
        "SELECT id FROM scripts WHERE name = 'operator'",
        [],
        |row| row.get(0),
    )?;
    let stranger = script(&mut store, platform, "stranger")?;
    store.set_scope(Scope::Project(tenant));
    let now = UnixMillis::now();
    let object = store.apply_custom_object("postgres", &valid_name("main"), apply("16")?, now)?;
    let bucket = store.create_bucket(RequestId::new(), &"data".parse()?, now)?;

    let refused = store
        .own(stranger, object.id, Owned::Bucket(bucket.id))
        .err();
    assert_eq!(
        refused.map(|error| error.category()),
        Some(Category::PermissionDenied)
    );

    // A record outside the kind's project is outside what its objects own.
    let other = project(&mut store, "other")?;
    store.set_scope(Scope::Project(other));
    let outside = store.create_bucket(RequestId::new(), &"outside".parse()?, now)?;
    let refused = store
        .own(operator, object.id, Owned::Bucket(outside.id))
        .err();
    assert_eq!(
        refused.map(|error| error.category()),
        Some(Category::PermissionDenied)
    );

    // The platform's own records may go with a tenant's object.
    store.set_scope(Scope::Project(platform));
    let above = store.create_bucket(RequestId::new(), &"above".parse()?, now)?;
    store.own(operator, object.id, Owned::Bucket(above.id))?;

    store.set_scope(Scope::Project(tenant));
    store.own(operator, object.id, Owned::Bucket(bucket.id))?;
    assert_eq!(store.get_owner(Owned::Bucket(bucket.id))?, Some(object.id));
    store.remove_owned_by_gone(now)?;
    assert!(store.find_bucket(bucket.id).is_ok());

    store.remove_custom_object("postgres", "main", Finalizers::Await, now)?;
    store.set_scope(Scope::All);
    store.remove_owned_by_gone(now)?;
    assert_eq!(store.get_owner(Owned::Bucket(bucket.id))?, None);
    store.set_scope(Scope::Project(tenant));
    assert!(store.find_bucket(bucket.id).is_err());
    store.set_scope(Scope::Project(platform));
    assert!(store.find_bucket(above.id).is_err());
    store.set_scope(Scope::Project(other));
    assert!(store.find_bucket(outside.id).is_ok());
    Ok(())
}
