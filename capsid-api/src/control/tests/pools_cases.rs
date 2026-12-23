use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(&[route::POOLS], dispatch(pools::List, &mut world.core))?;
    cases.hidden(
        &[route::POOLS],
        dispatch(
            pools::Deploy {
                request: pool::DeployRequest {
                    request_id: RequestId::new(),
                    spec: world.pool_spec.clone(),
                    recreate: false,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::POOL],
        dispatch(
            pools::Get {
                target: "agents".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::POOL],
        dispatch(
            pools::Change {
                target: "agents".into(),
                request: ChangeRequest {
                    request_id: RequestId::new(),
                    change: pool::Change::Pause,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::POOL_CLAIM],
        dispatch(
            pools::Claim {
                target: "agents".into(),
                request: ClaimRequest {
                    request_id: RequestId::new(),
                    ..world.claim_request.clone()
                },
            },
            &mut world.core,
        ),
    );
    cases.refused(
        &[route::POOL_CLAIM],
        dispatch(
            pools::Claim {
                target: "agents".into(),
                request: world.claim_request.clone(),
            },
            &mut world.core,
        ),
    );
    let claimed = || world.claim.id.to_string();
    cases.hidden(
        &[route::CLAIM],
        dispatch(pools::GetClaim { target: claimed() }, &mut world.core),
    );
    cases.hidden(
        &[route::CLAIM_CANCEL],
        dispatch(pools::CancelClaim { target: claimed() }, &mut world.core),
    );
    cases.hidden(
        &[route::CLAIM_RENEW],
        dispatch(
            pools::Renew {
                target: claimed(),
                request: pool::RenewRequest { lease_ms: None },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::CLAIM_RELEASE],
        dispatch(
            pools::Release {
                target: claimed(),
                request: ClaimRelease {
                    expected_attempt: world.instance.attempt,
                },
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_pools_and_claims_read_as_missing() -> Result {
    check(cases)
}
