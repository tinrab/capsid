use axum::http::Method;
use cell_model::{access::Permission, api::route};

use super::required;
use crate::testing::Result;

#[test]
fn test_routes_need_the_permission_their_method_implies() -> Result {
    let read = Some(Permission::Read);
    assert_eq!(required(&Method::GET, route::INSTANCE)?, read);
    assert_eq!(
        required(&Method::POST, route::INSTANCES)?,
        Some(Permission::Write)
    );
    assert_eq!(required(&Method::GET, route::PROJECTS)?, read);
    assert_eq!(
        required(&Method::POST, route::PROJECTS)?,
        Some(Permission::ClusterAdmin)
    );
    assert_eq!(
        required(&Method::GET, route::CLUSTER_NODES)?,
        Some(Permission::ClusterAdmin)
    );
    assert_eq!(
        required(&Method::POST, route::GUEST)?,
        Some(Permission::Internal)
    );
    assert_eq!(required(&Method::GET, route::HEALTH)?, None);
    assert!(required(&Method::GET, "/v1/unlisted").is_err());
    Ok(())
}
