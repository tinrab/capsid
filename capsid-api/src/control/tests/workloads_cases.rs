use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(
        &[route::WORKLOADS],
        dispatch(workloads::List { after: None }, &mut world.core).map(|page| page.records),
    )?;
    cases.refused(
        &[route::WORKLOADS],
        dispatch(
            workloads::Deploy {
                request: DeployRequest {
                    request_id: world.deploy_request,
                    spec: world.service.clone(),
                    expect: None,
                },
                owner: None,
            },
            &mut world.core,
        ),
    );
    // A plan sees only its own project, so A's world.service reads as world.a new one.
    let planned = dispatch(
        workloads::Plan {
            request: PlanRequest {
                spec: world.service.clone(),
            },
        },
        &mut world.core,
    )?;
    assert_eq!(planned.action, Action::Create);
    assert!(planned.generation.is_none());
    cases.covered.insert(route::WORKLOAD_PLANS);
    // Project A's records changed, but B's world.caller reads only B's events.
    let events = dispatch(
        events::List {
            caller: world.caller.clone(),
            query: Default::default(),
        },
        &mut world.core,
    )?;
    assert!(
        events
            .events
            .iter()
            .all(|event| event.project == world.b.id)
    );
    cases.covered.insert(route::EVENTS);
    let web = || "web".to_owned();
    cases.hidden(
        &[route::WORKLOAD],
        dispatch(workloads::Get { target: web() }, &mut world.core),
    );
    cases.hidden(
        &[route::WORKLOAD],
        dispatch(
            workloads::Get {
                target: world.workload.id.to_string(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_REVISIONS],
        dispatch(workloads::ListRevisions { target: web() }, &mut world.core),
    );
    cases.hidden(
        &[route::WORKLOAD_RUNS],
        dispatch(
            workloads::ListRuns {
                target: web(),
                after: None,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_RUN],
        dispatch(
            workloads::GetRun {
                target: web(),
                run: JobRunId::new(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_RETRY],
        dispatch(
            workloads::Retry {
                target: web(),
                request: RetryRequest {
                    request_id: RequestId::new(),
                    allow_unknown: false,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_ROLLBACK],
        dispatch(
            workloads::Rollback {
                target: web(),
                request: RollbackRequest {
                    request_id: RequestId::new(),
                    revision: world.workload.revision,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_TRAFFIC],
        dispatch(
            workloads::Traffic {
                target: web(),
                request: TrafficRequest { percent: 25 },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_PROMOTE],
        dispatch(
            workloads::Promote {
                target: web(),
                request: PromoteRequest {
                    request_id: RequestId::new(),
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_ACTION],
        dispatch(
            workloads::StartAction {
                target: web(),
                action: Name::create("flush")?,
                request: ActionRequest {
                    request_id: RequestId::new(),
                    ordinal: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_ACTION_STATUS],
        dispatch(
            workloads::CheckActionInstance {
                target: web(),
                instance: world.instance.id,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_SCALE],
        dispatch(
            workloads::Scale {
                target: web(),
                request: ScaleRequest {
                    request_id: RequestId::new(),
                    replicas: 3,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_AUTOSCALE],
        dispatch(
            workloads::Autoscale {
                target: web(),
                mutation: serde_json::from_value(json!({
                    "request_id": RequestId::new(), "action": "pause"
                }))?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_QUEUE],
        dispatch(workloads::Queue { target: web() }, &mut world.core),
    );
    cases.hidden(
        &[route::WORKLOAD_QUEUE],
        dispatch(
            workloads::QueueMutate {
                target: web(),
                mutation: serde_json::from_value(json!({
                    "request_id": RequestId::new(),
                    "operation": {"kind": "register", "reporter": ReporterId::new()},
                }))?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_QUEUE_REPORT],
        dispatch(
            workloads::QueueReport {
                target: web(),
                report: serde_json::from_value(json!({
                    "authority": {
                        "reporter": ReporterId::new(),
                        "epoch": uuid::Uuid::new_v4(),
                        "policy_generation": 1,
                    },
                    "sequence": 1, "queued": 0, "active": 0,
                    "oldest_waiting_ms": null, "workers": [],
                }))?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_REMOVE],
        dispatch(
            workloads::Remove {
                target: web(),
                request: workload::RemoveRequest {
                    request_id: RequestId::new(),
                    volumes: false,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKLOAD_MOVE],
        dispatch(
            relocations::MoveService {
                target: web(),
                request: moving(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_workloads_read_as_missing() -> Result {
    check(cases)
}
