use std::{fs, io::Read as _};

use capsid_core::{Category, testing::Result};
use capsid_model::{NodeId, private_network::Endpoint};
use capsid_protocol::durable::Page;

use super::*;

const SHARDS: u16 = 4;

struct Fixture {
    _directory: tempfile::TempDir,

    root: StateRoot,

    shards: Shards,

    caller: Caller,

    route: DurableRoute,
}

fn key_in(shard: u16) -> Result<String> {
    (0..1000)
        .map(|index| format!("key-{index}"))
        .find(|key| shard_of(key, SHARDS) == shard)
        .ok_or_else(|| "no key in the shard".into())
}

fn fixture() -> Result<Fixture> {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path().join("state"));
    fs::create_dir(&*root)?;
    let caller = Caller {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        project: ProjectId::DEFAULT,
    };
    let route = DurableRoute {
        class: DurableClassId::new(),
        project: caller.project,
        shard: 1,
        shards: SHARDS,
        generation: 2,
        owner: Some(Endpoint {
            instance: caller.instance,
            attempt: caller.attempt,
            node: NodeId::new(),
        }),
        replicas: Vec::new(),
        storage_mib: 1,
        call_only: false,
    };
    let shards = Shards::new(root.clone());
    shards.route(&Routes {
        durables: vec![route.clone()],
        ..Routes::default()
    })?;
    Ok(Fixture {
        _directory: directory,
        root,
        shards,
        caller,
        route,
    })
}

fn commit(route: &DurableRoute, key: &str, sequence: u64) -> Commit {
    Commit {
        class: route.class,
        shard: route.shard,
        generation: route.generation,
        key: key.to_owned(),
        sequence,
        page_size: 4096,
        size_pages: 1,
        pages: vec![Page {
            number: 1,
            data: vec![7; 4096],
        }],
    }
}

fn conflict(result: Result<impl Sized, Error>) -> bool {
    result.is_err_and(|error| error.category() == Category::Conflict)
}

#[test]
fn test_nothing_is_served_before_the_worker_reaches_its_controller() -> Result {
    let fixture = fixture()?;
    let key = key_in(1)?;
    let refused = fixture
        .shards
        .commit(fixture.caller, &commit(&fixture.route, &key, 1))
        .err()
        .ok_or("a commit was taken without a lease")?;
    assert_eq!(refused.category(), Category::Busy);

    let expired = Instant::now()
        .checked_sub(OWNER_LEASE + Duration::from_secs(1))
        .ok_or("no instant before the lease")?;
    fixture.shards.contacted(expired);
    assert!(fixture.shards.lease().is_err());

    fixture.shards.contacted(Instant::now());
    // An older contact does not shorten the lease.
    fixture.shards.contacted(expired);
    fixture.shards.lease()?;
    fixture
        .shards
        .commit(fixture.caller, &commit(&fixture.route, &key, 1))?;
    Ok(())
}

#[test]
fn test_only_the_owner_at_the_current_generation_commits_and_reads() -> Result {
    let fixture = fixture()?;
    fixture.shards.contacted(Instant::now());
    let (shards, route, caller) = (&fixture.shards, &fixture.route, fixture.caller);
    let key = key_in(1)?;
    assert!(shards.read(caller, route.class, &key, 1, 2)?.is_none());
    shards.commit(caller, &commit(route, &key, 1))?;
    let mut stored = shards
        .read(caller, route.class, &key, 1, 2)?
        .ok_or("no database")?;
    let mut data = Vec::new();
    stored.file.read_to_end(&mut data)?;
    assert_eq!((data, stored.sequence), (vec![7; 4096], 1));

    let other = Caller {
        attempt: AttemptId::new(),
        ..caller
    };
    assert!(conflict(shards.commit(other, &commit(route, &key, 2))));
    let foreign = Caller {
        project: ProjectId::new(),
        ..caller
    };
    assert!(conflict(shards.read(foreign, route.class, &key, 1, 2)));

    let mut stale = commit(route, &key, 2);
    stale.generation = 1;
    assert!(conflict(shards.commit(caller, &stale)));
    assert!(conflict(shards.read(caller, route.class, &key, 1, 3)));

    let elsewhere = key_in(2)?;
    assert!(conflict(
        shards.commit(caller, &commit(route, &elsewhere, 1))
    ));
    let mut unrouted = commit(route, &key_in(0)?, 1);
    unrouted.shard = 0;
    assert!(conflict(shards.commit(caller, &unrouted)));

    // The class's storage limit is 1 MiB.
    let mut large = commit(route, &key, 2);
    large.size_pages = 257;
    let full = shards
        .commit(caller, &large)
        .err()
        .ok_or("a database past the limit was accepted")?;
    assert_eq!(full.category(), Category::StorageFull);
    Ok(())
}

#[test]
fn test_a_removed_class_loses_its_storage_and_its_requests() -> Result {
    let fixture = fixture()?;
    fixture.shards.contacted(Instant::now());
    let key = key_in(1)?;
    fixture
        .shards
        .commit(fixture.caller, &commit(&fixture.route, &key, 1))?;
    let class = fixture.root.durable_class(fixture.route.class);
    assert!(class.exists());

    // A route that only disappears leaves the files.
    fixture.shards.route(&Routes::default())?;
    assert!(class.exists());

    fixture.shards.route(&Routes {
        durables: vec![fixture.route.clone()],
        removed_durables: vec![fixture.route.class],
        ..Routes::default()
    })?;
    assert!(!class.exists());
    assert!(conflict(
        fixture
            .shards
            .commit(fixture.caller, &commit(&fixture.route, &key, 2))
    ));
    assert!(!class.exists());
    Ok(())
}

#[test]
fn test_a_request_reaches_only_an_owner_here_at_the_current_generation() -> Result {
    let fixture = fixture()?;
    let route = &fixture.route;
    let owner = route.owner.ok_or("the route has no owner")?;
    let call = ObjectCall {
        class: route.class,
        key: key_in(1)?,
        shard: 1,
        generation: 2,
    };
    // Without a lease, nothing is served.
    assert!(fixture.shards.serving(owner.node, &call).is_err());

    fixture.shards.contacted(Instant::now());
    assert_eq!(fixture.shards.serving(owner.node, &call)?, owner);
    assert!(conflict(fixture.shards.serving(NodeId::new(), &call)));
    for wrong in [
        ObjectCall {
            generation: 1,
            ..call.clone()
        },
        ObjectCall {
            key: key_in(2)?,
            ..call.clone()
        },
        ObjectCall {
            shard: 2,
            ..call.clone()
        },
    ] {
        assert!(
            fixture.shards.serving(owner.node, &wrong).is_err(),
            "{wrong:?}"
        );
    }

    // A route only for calling serves no request, and takes no commit.
    fixture.shards.route(&Routes {
        durables: vec![DurableRoute {
            call_only: true,
            ..route.clone()
        }],
        ..Routes::default()
    })?;
    assert!(conflict(fixture.shards.serving(owner.node, &call)));
    assert!(conflict(
        fixture
            .shards
            .commit(fixture.caller, &commit(route, &call.key, 1))
    ));
    Ok(())
}

#[test]
fn test_a_caller_finds_the_route_of_a_keys_shard_in_its_own_project() -> Result {
    let fixture = fixture()?;
    let route = &fixture.route;
    let key = key_in(1)?;
    assert_eq!(
        fixture.shards.calling(route.project, route.class, &key)?,
        *route
    );
    // The worker has no route to the shard of this key.
    assert!(
        fixture
            .shards
            .calling(route.project, route.class, &key_in(2)?)
            .is_err()
    );
    assert!(
        fixture
            .shards
            .calling(ProjectId::new(), route.class, &key)
            .is_err()
    );
    assert!(
        fixture
            .shards
            .calling(route.project, DurableClassId::new(), &key)
            .is_err()
    );
    Ok(())
}
