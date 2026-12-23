use capsid_core::{Category, testing::Result};
use capsid_model::{
    Name, Valid,
    access::{ADMIN, CLUSTER_ADMIN, DEVELOPER, MEMBER, OPERATOR, Principal, Token, VIEWER},
    private_network::{Network, NetworkSpec},
    project::CreateRequest,
};

use super::*;
use crate::{Holder, scope::Scope, testing};

const NOW: UnixMillis = UnixMillis::from_ms(10);

fn token(store: &mut ControllerStore, name: &str, project: Option<ProjectId>) -> Result<Subject> {
    let token = Token {
        id: TokenId::new(),
        name: testing::valid_name(name),
        project,
        project_name: None,
        created_at: UnixMillis::from_ms(0),
        expires_at: UnixMillis::from_ms(1_000_000),
        created_by: Principal::Root,
        revoked_at: None,
    };
    store.create_token(RequestId::new(), &token, name, None)?;
    Ok(Subject::Token { id: token.id })
}

fn relationship(
    object: Object,
    project: Option<ProjectId>,
    role: &str,
    subject: &Subject,
) -> Relationship {
    Relationship {
        object,
        project,
        object_name: None,
        role: testing::valid_name(role),
        subject: subject.clone(),
        subject_name: None,
        created_at: NOW,
        created_by: Principal::Root,
        expires_at: None,
    }
}

fn grant(
    store: &mut ControllerStore,
    object: Object,
    project: Option<ProjectId>,
    role: &str,
    subject: &Subject,
) -> Result<()> {
    store.grant(
        RequestId::new(),
        &relationship(object, project, role, subject),
    )?;
    Ok(())
}

const INSTANCE_READ: Action = Action::new(ObjectKind::Instance, Verb::Read);

const INSTANCE_WRITE: Action = Action::new(ObjectKind::Instance, Verb::Write);

#[test]
fn test_a_role_on_a_project_reaches_its_records_and_no_other_project() -> Result {
    let mut store = testing::store()?;
    let a = testing::project(&mut store, "team-a")?;
    let b = testing::project(&mut store, "team-b")?;
    let member = token(&mut store, "member", Some(a))?;
    grant(&mut store, Object::project(a), Some(a), MEMBER, &member)?;
    let subject = Some(Holder::of(&member));
    assert_eq!(
        store.reach(subject, INSTANCE_WRITE, Some(a), NOW)?,
        Reach::Everything
    );
    assert_eq!(
        store.reach(subject, INSTANCE_WRITE, Some(b), NOW)?,
        Reach::Nothing
    );
    assert_eq!(
        store.reach(subject, INSTANCE_WRITE, None, NOW)?,
        Reach::Nothing
    );
    let token_write = Action::new(ObjectKind::Token, Verb::Write);
    assert_eq!(
        store.reach(subject, token_write, Some(a), NOW)?,
        Reach::Nothing
    );
    assert_eq!(store.reached_projects(subject, NOW)?, Some([a].into()));

    let operator = token(&mut store, "operator", None)?;
    grant(
        &mut store,
        Object::cluster(),
        None,
        CLUSTER_ADMIN,
        &operator,
    )?;
    assert_eq!(
        store.reach(Some(Holder::of(&operator)), INSTANCE_WRITE, Some(b), NOW)?,
        Reach::Everything
    );
    assert_eq!(
        store.reached_projects(Some(Holder::of(&operator)), NOW)?,
        None
    );
    assert_eq!(
        store.reach(None, INSTANCE_WRITE, None, NOW)?,
        Reach::Everything
    );
    Ok(())
}

fn network(store: &mut ControllerStore, name: &str) -> Result<Network> {
    Ok(store.create_private_network(
        RequestId::new(),
        Valid::create(NetworkSpec {
            name: name.parse()?,
            services: vec!["db:5432".parse()?],
            ordinals: Default::default(),
            holders: Default::default(),
            addresses: Default::default(),
            imports: Default::default(),
        })?,
        NOW,
    )?)
}

const NETWORK_READ: Action = Action::new(ObjectKind::Network, Verb::Read);

const NETWORK_WRITE: Action = Action::new(ObjectKind::Network, Verb::Write);

#[test]
fn test_a_role_on_one_record_reaches_only_that_record_until_it_is_gone() -> Result {
    let mut store = testing::store()?;
    let app = network(&mut store, "app")?;
    let other = network(&mut store, "other")?;
    let viewer = token(&mut store, "viewer", Some(ProjectId::DEFAULT))?;
    let resolved = store.resolve_object(&"network/app".parse()?)?;
    assert_eq!(resolved.object.id, app.id.to_string());
    grant(
        &mut store,
        resolved.object.clone(),
        resolved.project,
        VIEWER,
        &viewer,
    )?;
    let subject = Some(Holder::of(&viewer));
    let project = Some(ProjectId::DEFAULT);
    assert_eq!(
        store.reach(subject, NETWORK_READ, project, NOW)?,
        Reach::Objects([app.id.to_string()].into())
    );
    assert_eq!(
        store.reach(subject, NETWORK_WRITE, project, NOW)?,
        Reach::Nothing
    );
    assert!(store.holds(subject, NETWORK_READ, &resolved.object, project, NOW)?);
    let other = Object {
        kind: ObjectKind::Network,
        id: other.id.to_string(),
    };
    assert!(!store.holds(subject, NETWORK_READ, &other, project, NOW)?);

    store.remove_private_network(app.id)?;
    assert!(store.resolve_object(&"network/app".parse()?).is_err());
    let by_id = format!("network/{}", app.id).parse()?;
    assert_eq!(store.resolve_object(&by_id)?.object.id, app.id.to_string());
    // The next write prunes the relationship on the removed record.
    let outsider = token(&mut store, "outsider", None)?;
    grant(&mut store, Object::cluster(), None, VIEWER, &outsider)?;
    assert_eq!(store.list_relationships_of(&viewer, NOW)?, []);
    Ok(())
}

#[test]
fn test_a_secret_made_again_under_its_name_inherits_no_grant() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let viewer = token(&mut store, "viewer", Some(project))?;
    store.put_secret(RequestId::new(), &keyring, "registry", None, b"one", NOW)?;
    let first = store.resolve_object(&"secret/registry".parse()?)?;
    grant(
        &mut store,
        first.object.clone(),
        first.project,
        VIEWER,
        &viewer,
    )?;
    store.remove_secret("registry")?;
    store.put_secret(RequestId::new(), &keyring, "registry", None, b"two", NOW)?;
    let second = store.resolve_object(&"secret/registry".parse()?)?;
    let read = Action::new(ObjectKind::Secret, Verb::Read);
    let subject = Some(Holder::of(&viewer));
    assert!(store.holds(subject, read, &first.object, Some(project), NOW)?);
    assert!(!store.holds(subject, read, &second.object, Some(project), NOW)?);
    Ok(())
}

#[test]
fn test_granting_needs_access_write_and_every_action_of_the_role() -> Result {
    let mut store = testing::store()?;
    let a = testing::project(&mut store, "team-a")?;
    let admin = token(&mut store, "admin", Some(a))?;
    let member = token(&mut store, "member", Some(a))?;
    grant(&mut store, Object::project(a), Some(a), ADMIN, &admin)?;
    grant(&mut store, Object::project(a), Some(a), MEMBER, &member)?;
    let project = Resolved {
        object: Object::project(a),
        project: Some(a),
        name: "team-a".into(),
    };
    let cluster = Resolved {
        object: Object::cluster(),
        project: None,
        name: "cluster".into(),
    };
    assert!(store.may_grant(Some(Holder::of(&admin)), MEMBER, &project, NOW)?);
    assert!(store.may_grant(Some(Holder::of(&admin)), ADMIN, &project, NOW)?);
    assert!(!store.may_grant(Some(Holder::of(&admin)), OPERATOR, &project, NOW)?);
    assert!(!store.may_grant(Some(Holder::of(&admin)), VIEWER, &cluster, NOW)?);
    assert!(!store.may_grant(Some(Holder::of(&member)), VIEWER, &project, NOW)?);
    assert!(store.may_grant(None, CLUSTER_ADMIN, &cluster, NOW)?);

    let operator = token(&mut store, "operator", None)?;
    grant(&mut store, Object::cluster(), None, OPERATOR, &operator)?;
    let operator = Some(Holder::of(&operator));
    // On a project it grants also what it does not hold there itself.
    let secret = Action::new(ObjectKind::Secret, Verb::Write);
    assert!(!store.holds(operator, secret, &project.object, project.project, NOW)?);
    assert!(store.may_grant(operator, MEMBER, &project, NOW)?);
    assert!(store.may_grant(operator, ADMIN, &project, NOW)?);
    // On the cluster it grants only what it holds.
    assert!(store.may_grant(operator, OPERATOR, &cluster, NOW)?);
    assert!(!store.may_grant(operator, CLUSTER_ADMIN, &cluster, NOW)?);

    let root = token(&mut store, "root", None)?;
    grant(&mut store, Object::cluster(), None, CLUSTER_ADMIN, &root)?;
    let root = Some(Holder::of(&root));
    assert!(store.may_grant(root, CLUSTER_ADMIN, &cluster, NOW)?);
    Ok(())
}

#[test]
fn test_relationships_expire_and_leave_with_their_token_and_project() -> Result {
    let mut store = testing::store()?;
    let a = testing::project(&mut store, "team-a")?;
    let brief = token(&mut store, "brief", Some(a))?;
    let lasting = token(&mut store, "lasting", Some(a))?;
    let mut expiring = relationship(Object::project(a), Some(a), MEMBER, &brief);
    expiring.expires_at = Some(UnixMillis::from_ms(20));
    store.grant(RequestId::new(), &expiring)?;
    grant(&mut store, Object::project(a), Some(a), VIEWER, &lasting)?;
    assert_eq!(store.list_relationships_of(&brief, NOW)?.len(), 1);
    assert_eq!(
        store.list_relationships_of(&brief, UnixMillis::from_ms(20))?,
        []
    );

    let Subject::Token { id } = lasting else {
        unreachable!("the subject is a token");
    };
    store.revoke_token(id, Scope::Project(a), NOW)?;
    assert_eq!(store.list_relationships_of(&lasting, NOW)?, []);

    let other = token(&mut store, "other", Some(a))?;
    grant(&mut store, Object::project(a), Some(a), VIEWER, &other)?;
    store.remove_project("team-a")?;
    assert_eq!(store.list_relationships(Scope::All, NOW)?, []);
    Ok(())
}

#[test]
fn test_a_grant_answers_a_repeat_only_with_the_same_lifetime() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let subject = token(&mut store, "ci", Some(team))?;
    let request = RequestId::new();
    let lasting = |created_at: UnixMillis, lifetime_ms| Relationship {
        created_at,
        expires_at: Some(created_at.after(lifetime_ms)),
        ..relationship(Object::project(team), Some(team), MEMBER, &subject)
    };
    let granted = store.grant(request, &lasting(NOW, 20))?;
    assert_eq!(store.grant(request, &lasting(NOW.after(5), 20))?, granted);
    let error = store
        .grant(request, &lasting(NOW.after(5), 30))
        .err()
        .ok_or("expected an error")?;
    assert_eq!(error.category(), Category::Conflict, "{error}");
    Ok(())
}

#[test]
fn test_a_full_cluster_still_changes_a_grant_it_has() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let subject = token(&mut store, "ci", Some(team))?;
    grant(
        &mut store,
        Object::project(team),
        Some(team),
        MEMBER,
        &subject,
    )?;
    {
        let tx = store.connection.write()?;
        records::execute(
            &tx,
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
             INSERT INTO relationships
                (object_kind, object_id, project, role, subject_kind, subject_id, expires_at, record)
             SELECT 'cluster', '', NULL, 'viewer', 'filler', i, NULL, '{}' FROM n",
            [MAX_RELATIONSHIPS],
        )?;
        tx.commit()?;
    }

    let mut brief = relationship(Object::project(team), Some(team), MEMBER, &subject);
    brief.expires_at = Some(NOW.after(20));
    store.grant(RequestId::new(), &brief)?;
    assert_eq!(store.list_relationships_of(&subject, NOW)?, [brief]);

    let other = token(&mut store, "other", Some(team))?;
    let error = store
        .grant(
            RequestId::new(),
            &relationship(Object::project(team), Some(team), MEMBER, &other),
        )
        .err()
        .ok_or("expected an error")?;
    assert_eq!(error.category(), Category::QuotaExceeded, "{error}");
    Ok(())
}

#[test]
fn test_custom_roles_replace_and_leave_only_when_ungranted() -> Result {
    let mut store = testing::store()?;
    let reader = Role {
        name: testing::valid_name("reader"),
        owner: None,
        actions: vec!["instance.read".parse()?, "*.output".parse()?],
        built_in: false,
    };
    store.put_role(None, &reader)?;
    assert!(store.find_role(None, "reader")?.allows(INSTANCE_READ));
    assert!(matches!(
        store.put_role(
            None,
            &Role {
                name: Name::built_in(MEMBER),
                owner: None,
                ..reader.clone()
            }
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));
    let subject = token(&mut store, "ci", None)?;
    grant(&mut store, Object::cluster(), None, "reader", &subject)?;
    assert!(matches!(
        store.remove_role(None, "reader"),
        Err(ref error) if error.category() == Category::Conflict
    ));
    store.revoke(&Object::cluster(), "reader", &subject, NOW)?;
    store.remove_role(None, "reader")?;
    assert!(store.find_role(None, "reader").is_err());
    assert!(
        grant(&mut store, Object::cluster(), None, "reader", &subject).is_err(),
        "a missing role was granted"
    );
    Ok(())
}

#[test]
fn test_a_role_on_a_project_reaches_the_projects_below_it() -> Result {
    let mut store = testing::store()?;
    let x = testing::project(&mut store, "x")?;
    let acme = testing::project(&mut store, "x/acme")?;
    let y = testing::project(&mut store, "y")?;
    let admin = token(&mut store, "admin", Some(x))?;
    grant(&mut store, Object::project(x), Some(x), MEMBER, &admin)?;
    let subject = Some(Holder::of(&admin));
    assert_eq!(
        store.reach(subject, INSTANCE_WRITE, Some(acme), NOW)?,
        Reach::Everything
    );
    assert!(store.reaches_project(subject, acme, NOW)?);
    assert!(!store.reaches_project(subject, y, NOW)?);

    // A role owned by `x` is named by grants in its subtree only.
    let reader = Role {
        name: testing::valid_name("reader"),
        owner: None,
        actions: vec![ActionPattern::exact(ObjectKind::Instance, Verb::Read)],
        built_in: false,
    };
    store.put_role(Some(x), &reader)?;
    assert_eq!(store.find_role(Some(acme), "reader")?.owner, Some(x));
    assert!(store.find_role(Some(y), "reader").is_err());
    assert!(store.find_role(None, "reader").is_err());
    let viewer = token(&mut store, "viewer", Some(acme))?;
    grant(
        &mut store,
        Object::project(acme),
        Some(acme),
        "reader",
        &viewer,
    )?;
    assert!(store.holds(
        Some(Holder::of(&viewer)),
        INSTANCE_READ,
        &Object::project(acme),
        Some(acme),
        NOW
    )?);
    assert!(!store.holds(
        Some(Holder::of(&viewer)),
        INSTANCE_WRITE,
        &Object::project(acme),
        Some(acme),
        NOW
    )?);
    assert!(grant(&mut store, Object::project(y), Some(y), "reader", &viewer).is_err());
    assert!(matches!(
        store.remove_role(Some(x), "reader"),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_a_project_created_with_act_is_administered_by_its_creator_alone() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let developer = token(&mut store, "developer", Some(team))?;
    grant(
        &mut store,
        Object::project(team),
        Some(team),
        DEVELOPER,
        &developer,
    )?;
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: "team/dev-ana".into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    let created_by = Principal::Root;
    let own = store.create_project_by(&request, NOW, &created_by, Some(&developer))?;
    assert_eq!(own.created_by, Some(created_by.clone()));
    let own = own.id;
    // A repeated request finds the project and writes no second grant.
    store.create_project_by(&request, NOW, &created_by, Some(&developer))?;
    let sibling = testing::project(&mut store, "team/dev-bo")?;

    let holder = Some(Holder::of(&developer));
    let project_write = Action::new(ObjectKind::Project, Verb::Write);
    assert!(store.holds(
        holder,
        INSTANCE_WRITE,
        &Object::project(own),
        Some(own),
        NOW
    )?);
    assert!(store.holds(holder, project_write, &Object::project(own), Some(own), NOW)?);
    assert!(!store.holds(
        holder,
        INSTANCE_WRITE,
        &Object::project(team),
        Some(team),
        NOW
    )?);
    assert!(!store.holds(
        holder,
        INSTANCE_WRITE,
        &Object::project(sibling),
        Some(sibling),
        NOW
    )?);
    assert!(store.holds(
        holder,
        INSTANCE_READ,
        &Object::project(sibling),
        Some(sibling),
        NOW
    )?);
    let granted = store.list_relationships_on(&Object::project(own), NOW)?;
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].role, ADMIN);
    Ok(())
}

#[test]
fn test_changing_a_granted_role_needs_what_granting_it_would() -> Result {
    let mut store = testing::store()?;
    let a = testing::project(&mut store, "team-a")?;
    let operator = token(&mut store, "operator", None)?;
    grant(&mut store, Object::cluster(), None, OPERATOR, &operator)?;
    let admin = token(&mut store, "admin", Some(a))?;
    grant(&mut store, Object::project(a), Some(a), ADMIN, &admin)?;
    let root = token(&mut store, "root", None)?;
    grant(&mut store, Object::cluster(), None, CLUSTER_ADMIN, &root)?;
    let [operator, admin, root] = [&operator, &admin, &root].map(|who| Some(Holder::of(who)));

    let role = |owner, actions: &[&str]| -> Result<Role> {
        Ok(Role {
            name: testing::valid_name("extra"),
            owner,
            actions: actions
                .iter()
                .map(|action| action.parse())
                .collect::<Result<_, _>>()?,
            built_in: false,
        })
    };
    let narrow = role(None, &["project.read"])?;
    let broad = role(None, &["*"])?;
    // Nobody holds the role yet.
    assert_eq!(store.refused_role_change(operator, &broad, NOW)?, None);
    store.put_role(None, &narrow)?;
    assert_eq!(store.refused_role_change(operator, &broad, NOW)?, None);

    // On a project, `access.write` on the cluster is enough.
    let member = token(&mut store, "holder", None)?;
    grant(&mut store, Object::project(a), Some(a), "extra", &member)?;
    assert_eq!(store.refused_role_change(operator, &broad, NOW)?, None);
    let project = Some(Object::project(a));
    assert_eq!(store.refused_role_change(admin, &broad, NOW)?, project);

    // On the cluster, the operator can't give what it doesn't hold.
    grant(&mut store, Object::cluster(), None, "extra", &member)?;
    let cluster = Some(Object::cluster());
    assert_eq!(store.refused_role_change(operator, &broad, NOW)?, cluster);
    assert_eq!(store.refused_role_change(operator, &narrow, NOW)?, None);
    assert_eq!(store.refused_role_change(root, &broad, NOW)?, None);
    assert_eq!(store.refused_role_change(None, &broad, NOW)?, None);

    // A project's role of the same name takes over the grants in the project
    // only.
    let own = role(Some(a), &["instance.*"])?;
    assert_eq!(store.refused_role_change(admin, &own, NOW)?, None);
    let own = role(Some(a), &["*"])?;
    assert_eq!(store.refused_role_change(admin, &own, NOW)?, project);
    store.put_role(Some(a), &role(Some(a), &["instance.*"])?)?;
    store.revoke(&Object::cluster(), "extra", &member, NOW)?;
    assert_eq!(store.refused_role_change(admin, &broad, NOW)?, None);
    Ok(())
}
