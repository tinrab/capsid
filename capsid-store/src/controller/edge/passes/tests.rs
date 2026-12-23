use capsid_core::testing::Result;
use capsid_host::secret::Keyring;
use capsid_identity::workload::verify_pass;
use capsid_model::{
    RequestId, Valid,
    access::{DEVELOPER, Relationship, VIEWER},
    edge::Access,
    oidc::Session,
};

use super::*;
use crate::{
    testing,
    testing::oidc::{provider, session},
};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

const HOST: &str = "box.localhost";

struct World {
    store: ControllerStore,

    keyring: Keyring,

    project: ProjectId,

    session: Session,
}

impl World {
    // Alice, signed in, with `role` in a project that has a route for people.
    fn create(role: &str) -> Result<Self> {
        let mut store = testing::store()?;
        let keyring = testing::keyring(&mut store)?;
        let project = ProjectId::DEFAULT;
        store.maintain_identity(&keyring.root()?, NOW)?;
        let okta = provider(Some(project))?;
        store.create_oidc(&keyring, &okta, None)?;
        let session = session(okta.id, project, NOW);
        store.open_session(&session, "aaaa", None)?;
        let spec = serde_json::from_value(serde_json::json!({
            "host": HOST,
            "access": "people",
            "target": {"kind": "service", "service": "box", "port": 5173},
        }))?;
        store.put_route(&"box".parse()?, Valid::create(spec)?, NOW)?;
        let mut world = Self {
            store,
            keyring,
            project,
            session,
        };
        world.grant(role)?;
        Ok(world)
    }

    fn alice(&self) -> Subject {
        Subject::Person {
            provider: self.session.provider,
            name: self.session.person.clone(),
        }
    }

    fn grant(&mut self, role: &str) -> Result {
        let relationship = Relationship {
            object: Object::project(self.project),
            project: Some(self.project),
            object_name: None,
            role: testing::valid_name(role),
            subject: self.alice(),
            subject_name: None,
            created_at: NOW,
            created_by: Principal::Root,
            expires_at: None,
        };
        self.store.grant(RequestId::new(), &relationship)?;
        Ok(())
    }

    fn open(&mut self, ticket: &str) -> Result<UnixMillis> {
        let opener = Opener {
            principal: Principal::Person {
                provider: self.session.provider,
                provider_name: self.session.provider_name.clone(),
                name: self.session.person.clone(),
                session: self.session.id,
            },
            subject: Some(self.alice()),
            groups: Vec::new(),
            expires_at: Some(self.session.expires_at),
        };
        let address = format!("http://{HOST}:8443/a?b=c").parse()?;
        Ok(self
            .store
            .create_pass(self.project, address, opener, ticket, NOW)?)
    }

    fn enter(&mut self, host: &str, ticket: &str, now: UnixMillis) -> Result<Option<Entered>> {
        Ok(self.store.enter(&self.keyring.root()?, host, ticket, now)?)
    }

    fn withdrawn(&self) -> Result<usize> {
        Ok(self.store.edge_table(NOW)?.withdrawn.len())
    }
}

#[test]
fn test_a_ticket_works_once_for_a_minute_on_its_host() -> Result {
    let mut world = World::create(DEVELOPER)?;
    let until = world.open("late")?;
    assert_eq!(until, NOW + TICKET_TTL);
    assert!(world.enter(HOST, "late", until)?.is_none());

    world.open("good")?;
    assert!(world.enter(HOST, "other", NOW)?.is_none());
    assert!(world.enter("other.localhost", "good", NOW)?.is_none());
    let entered = world.enter(HOST, "good", NOW)?.ok_or("refused")?;
    assert_eq!(entered.path, "/a?b=c");
    assert_eq!(
        entered.expires_at,
        world.session.expires_at.min(NOW + PASS_TTL)
    );
    assert!(world.enter(HOST, "good", NOW)?.is_none());

    let table = world.store.edge_table(NOW)?;
    assert!(table.admits_people(HOST));
    let claims = verify_pass(&entered.pass, &table.identity, NOW)?;
    assert_eq!((claims.aud.as_str(), claims.project), (HOST, world.project));
    assert!(table.withdrawn.is_empty());
    Ok(())
}

#[test]
fn test_a_pass_ends_with_its_session_and_with_its_role() -> Result {
    let mut world = World::create(DEVELOPER)?;
    world.open("one")?;
    world.enter(HOST, "one", NOW)?.ok_or("refused")?;
    world.open("two")?;
    let (project, alice) = (Object::project(world.project), world.alice());
    world.store.revoke(&project, DEVELOPER, &alice, NOW)?;
    assert_eq!(world.withdrawn()?, 1);
    // A ticket follows the role too.
    assert!(world.enter(HOST, "two", NOW)?.is_none());

    // To read the project's records isn't to see what its programs show.
    world.grant(VIEWER)?;
    assert_eq!(world.withdrawn()?, 1);
    world.grant(DEVELOPER)?;
    assert_eq!(world.withdrawn()?, 0);
    world.store.revoke_session(world.session.id, NOW)?;
    assert_eq!(world.withdrawn()?, 1);
    Ok(())
}

#[test]
fn test_an_address_finds_the_route_with_the_longest_path() -> Result {
    let mut world = World::create(DEVELOPER)?;
    let spec = serde_json::from_value(serde_json::json!({
        "host": HOST,
        "path": "/api",
        "target": {"kind": "service", "service": "api", "port": 80},
    }))?;
    world
        .store
        .put_route(&"api".parse()?, Valid::create(spec)?, NOW)?;
    let access = |host: &str, path: &str| -> Result<Option<Access>> {
        let route = world.store.route_at(host, path)?;
        Ok(route.map(|route| route.spec.access))
    };
    assert_eq!(access(HOST, "/a")?, Some(Access::People));
    assert_eq!(access(HOST, "/api/a")?, Some(Access::Key));
    assert_eq!(access("other.localhost", "/")?, None);
    Ok(())
}
