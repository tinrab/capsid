use capsid_core::{
    Category,
    units::{HOUR_MS, MINUTE_MS},
};
use capsid_model::{
    Egress, EgressPolicy, Instance, InstanceId, InstanceSpec,
    change::{Change, ChangeRequest, Delay, EgressChange},
    profile::{Ceiling, LimitsUpdate, PolicyUpdate, ProfileUpdate},
    project::{CreateRequest, EgressMode},
};

use super::*;
use crate::{scope::Scope, testing};

fn change(
    store: &mut ControllerStore,
    id: InstanceId,
    change: Change,
    at: UnixMillis,
) -> capsid_database::Result<Instance> {
    let request = ChangeRequest {
        request_id: RequestId::new(),
        change,
    };
    store.change_instance(id, request, at)
}

fn refused(result: capsid_database::Result<Instance>) -> Option<Category> {
    result.err().map(|error| error.category())
}

#[test]
fn test_a_change_stays_within_the_profile_however_often_it_is_made() -> Result {
    let mut store = testing::store()?;
    let plan = testing::valid_name("plan");
    store.put_profile(
        None,
        &plan,
        &ProfileUpdate {
            limits: LimitsUpdate {
                ceilings: vec![(Ceiling::InstanceLifetimeMs, Some(2 * HOUR_MS))],
                ..LimitsUpdate::default()
            },
            policy: PolicyUpdate {
                egress: Some(EgressMode::Policies),
                ..PolicyUpdate::default()
            },
            ..ProfileUpdate::default()
        },
    )?;
    let start = UnixMillis::from_ms(1);
    let team = store.create_project(
        &CreateRequest {
            request_id: RequestId::new(),
            path: "team".into(),
            kind: None,
            profile: Some(plan),
            labels: Default::default(),
        },
        start,
    )?;
    store.set_scope(Scope::Project(team.id));
    let sandbox = store
        .create_instance(testing::new_instance(
            RequestId::new(),
            InstanceSpec {
                egress: EgressPolicy::Closed,
                lifetime_ms: Some(HOUR_MS),
                ..testing::small_spec("agent")
            },
        ))?
        .instance;
    let began = sandbox.runs_since;

    let open = Change {
        egress: Some(EgressChange::Set(Egress::Public)),
        ..Change::default()
    };
    assert_eq!(
        refused(change(&mut store, sandbox.id, open, began)),
        Some(Category::PermissionDenied)
    );

    let hour_more = Change {
        lifetime: Some(Delay::AfterMs(HOUR_MS)),
        ..Change::default()
    };
    let later = began.after(50 * MINUTE_MS);
    let extended = change(&mut store, sandbox.id, hour_more.clone(), later)?;
    assert_eq!(extended.lifetime_ends_at, Some(later.after(HOUR_MS)));
    let too_late = later.after(50 * MINUTE_MS);
    assert!(refused(change(&mut store, sandbox.id, hour_more, too_late)).is_some());
    assert_eq!(store.find_instance(sandbox.id)?.changes, 1);
    Ok(())
}
