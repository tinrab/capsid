use capsid_core::{Category, testing::Result};
use capsid_egress::lease::{Answer, Ask, Owner, Portion, Question, Terms};
use capsid_host::secret::Keyring;
use capsid_identity::gateway_ca::LeafRequest;
use capsid_model::{
    AttemptId, Egress, Instance, InstanceSpec, Launch, NodeId, RunSpec, SecretReference,
};
use capsid_protocol::ContentDigest;
use serde_json::json;

use crate::{
    controller::egress::*,
    testing::{self, new_instance},
};

fn policy(value: serde_json::Value) -> Result<Valid<Policy>> {
    Ok(Valid::create(serde_json::from_value(value)?)?)
}

fn put(
    store: &mut ControllerStore,
    expected: Option<&Entry>,
    value: serde_json::Value,
) -> Result<Entry> {
    Ok(store.put_egress(
        RequestId::new(),
        "agent",
        expected.map(|entry| entry.reference),
        policy(value)?,
        UnixMillis::from_ms(1),
    )?)
}

fn put_secret(
    store: &mut ControllerStore,
    keyring: &Keyring,
    expected: Option<SecretReference>,
    value: &str,
) -> Result<SecretReference> {
    let secret = store.put_secret(
        RequestId::new(),
        keyring,
        "github",
        expected,
        value.as_bytes(),
        UnixMillis::now(),
    )?;
    Ok(secret.reference)
}

fn following(store: &mut ControllerStore, entry: &Entry) -> Result<Instance> {
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Follows(entry.in_use()),
        ..testing::spec("agent")
    };
    Ok(store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance)
}

fn ask(
    store: &mut ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    ask: Ask,
) -> capsid_database::Result<Answer> {
    let owner = Owner {
        instance: instance.id,
        attempt: instance.attempt,
    };
    store.answer_egress(
        instance.worker,
        Question { owner, ask },
        keyring,
        UnixMillis::now(),
    )
}

fn terms(
    store: &mut ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    known: Option<ContentDigest>,
) -> Result<(ContentDigest, Option<Box<Terms>>)> {
    let lease = Ask::Lease { known, seen: None };
    let Answer::Lease { version, terms, .. } = ask(store, keyring, instance, lease)? else {
        return Err("no lease".into());
    };
    Ok((version, terms))
}

#[test]
fn test_instances_follow_their_policy_and_its_secrets() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    let name: SecretName = "github".parse()?;
    let secret = put_secret(&mut store, &keyring, None, "first")?;
    let rule = json!({"secret": "github", "host": "github.com"});
    let first = put(&mut store, None, json!({"reach": [], "secrets": [rule]}))?;
    let instance = following(&mut store, &first)?;

    let (version, first_terms) = terms(&mut store, &keyring, &instance, None)?;
    let first_terms = first_terms.ok_or("no terms")?;
    assert_eq!(first_terms.secrets[&name].expose(), "first");
    let known = Some(version.clone());
    assert_eq!(
        terms(&mut store, &keyring, &instance, known.clone())?,
        (version, None)
    );

    put_secret(&mut store, &keyring, Some(secret), "second")?;
    let (version, rotated) = terms(&mut store, &keyring, &instance, known)?;
    let rotated = rotated.ok_or("no terms after a rotation")?;
    assert_eq!(rotated.secrets[&name].expose(), "second");

    let wider = json!({"reach": ["example.com"], "secrets": [rule]});
    put(&mut store, Some(&first), wider)?;
    let (_, changed) = terms(&mut store, &keyring, &instance, Some(version))?;
    let changed = changed.ok_or("no terms after a new revision")?;
    assert_ne!(changed.policy, rotated.policy);
    Ok(())
}

#[test]
fn test_a_limit_holds_over_helpers_that_die_with_their_part() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    let limited = json!({"reach": "any", "limits": {"requests": 10}});
    let entry = put(&mut store, None, limited)?;
    let instance = following(&mut store, &entry)?;
    let mut take = |requests| {
        let wanted = Portion { requests, bytes: 0 };
        match ask(&mut store, &keyring, &instance, Ask::Take(wanted))? {
            Answer::Taken(given) => Ok(given.requests),
            _ => Err("nothing taken".into()),
        }
    };
    let taken: Result<Vec<u64>> = [6, 6, 6].into_iter().map(&mut take).collect();
    assert_eq!(taken?, [6, 4, 0]);

    let rest = Portion {
        requests: 3,
        bytes: 0,
    };
    ask(&mut store, &keyring, &instance, Ask::GiveBack(rest))?;
    let left = store.egress_status(&instance)?.left.ok_or("no limits")?;
    assert_eq!(left.requests, Some(3));
    Ok(())
}

#[test]
fn test_a_worker_gets_only_what_its_own_attempts_may_have() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    store.ensure_gateway_authority(&keyring.root()?, UnixMillis::now())?;
    put_secret(&mut store, &keyring, None, "token")?;
    let rule = json!({"secret": "github", "host": "github.com"});
    let reach = json!({"reach": ["example.com"], "secrets": [rule]});
    let entry = put(&mut store, None, reach)?;
    let instance = following(&mut store, &entry)?;

    let certify = |host: &str| -> Result<Ask> {
        Ok(Ask::Certify {
            host: host.parse()?,
            request: LeafRequest::generate()?.pem().to_owned(),
        })
    };
    let granted = ask(&mut store, &keyring, &instance, certify("github.com")?)?;
    assert!(matches!(granted, Answer::Certificate(_)));
    assert!(matches!(
        ask(&mut store, &keyring, &instance, certify("example.com")?),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));

    let mut foreign = instance.clone();
    foreign.worker = NodeId::new();
    let mut earlier = instance;
    earlier.attempt = AttemptId::new();
    for instance in [foreign, earlier] {
        let lease = Ask::Lease {
            known: None,
            seen: None,
        };
        assert!(matches!(
            ask(&mut store, &keyring, &instance, lease)?,
            Answer::Ended
        ));
    }
    Ok(())
}

#[test]
fn test_a_policy_in_use_keeps_its_kind_of_reach_and_its_place() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    put_secret(&mut store, &keyring, None, "token")?;
    let hosts = json!({
        "reach": ["example.com"],
        "secrets": [{"secret": "github", "host": "github.com"}],
    });
    let entry = put(&mut store, None, hosts)?;
    following(&mut store, &entry)?;
    for reach in ["any", "public"] {
        assert!(put(&mut store, Some(&entry), json!({"reach": reach})).is_err());
    }
    let removed = store.remove_egress(RequestId::new(), entry.reference, UnixMillis::now());
    assert!(removed.is_err());
    assert!(store.remove_secret("github").is_err());
    Ok(())
}

#[test]
fn test_a_launch_uses_the_secrets_that_it_names_until_it_ends() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let mut launch = Launch::new("fixture".to_owned());
    launch.egress = serde_json::from_value(json!({"allow": {
        "hosts": ["pypi.org"], "secrets": ["GITHUB_TOKEN=github@github.com"],
    }}))?;
    // The secret of another project is as good as none.
    let other = testing::project(&mut store, "other")?;
    store.set_scope(Scope::Project(other));
    put_secret(&mut store, &keyring, None, "token")?;
    store.set_scope(Scope::Project(project));
    assert!(store.resolve_launch(&mut launch.clone()).is_err());
    put_secret(&mut store, &keyring, None, "token")?;

    let [mut first, mut equal, mut later] = [launch.clone(), launch.clone(), launch];
    store.resolve_launch(&mut first)?;
    store.resolve_launch(&mut equal)?;
    assert_eq!(first.egress, equal.egress);
    assert!(first.environment.contains_key("GITHUB_TOKEN"));
    assert_eq!(store.page_egress(None)?.records, []);

    store.remove_secret("github")?;
    put_secret(&mut store, &keyring, None, "token")?;
    store.resolve_launch(&mut later)?;
    assert_ne!(first.egress, later.egress);
    store.begin_run(
        RequestId::new(),
        RunSpec::new("agent".parse()?, later),
        testing::pulled(),
        UnixMillis::now(),
    )?;
    assert!(store.remove_secret("github").is_err());
    Ok(())
}

#[test]
fn test_a_launch_can_only_follow_a_policy_of_its_project() -> Result {
    let (mut store, _, _) = testing::keyed_project()?;
    let entry = put(&mut store, None, json!({"reach": ["example.com"]}))?;
    let other = testing::project(&mut store, "other")?;
    store.set_scope(Scope::Project(other));
    assert!(following(&mut store, &entry).is_err());
    let mut named = Launch::new("fixture".to_owned());
    named.egress = Egress::Policy("agent".parse()?);
    assert!(store.resolve_launch(&mut named).is_err());
    Ok(())
}
