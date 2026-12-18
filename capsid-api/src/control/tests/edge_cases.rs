use capsid_core::{Category, testing::Result};
use capsid_model::{
    RequestId,
    api::route,
    edge::{self, KeyGrant},
};

use crate::control::{
    edge::{CreateKey, Get, List, ListKeys, Open, Put, Remove, RemoveKey},
    tests::{Coverage, World, dispatch, web_route},
};

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(&[route::ROUTES], dispatch(List, &mut world.core))?;
    cases.hidden(
        &[route::EDGE_ROUTE],
        dispatch(
            Get {
                target: "web".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::EDGE_ROUTE_REMOVE],
        dispatch(
            Remove {
                target: "web".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::ROUTE_PASSES],
        dispatch(
            Open {
                caller: world.caller.clone(),
                address: "https://web.example/".parse()?,
            },
            &mut world.core,
        ),
    );
    // The host is in use, whatever the path.
    let taken = dispatch(
        Put {
            caller: world.caller.clone(),
            name: "web".parse()?,
            spec: web_route("/other")?,
        },
        &mut world.core,
    );
    assert_eq!(
        taken.err().map(|error| error.category()),
        Some(Category::Conflict)
    );

    cases.empty(&[route::API_KEYS], dispatch(ListKeys, &mut world.core))?;
    cases.hidden(
        &[route::API_KEY_REMOVE],
        dispatch(
            RemoveKey {
                target: "app".into(),
            },
            &mut world.core,
        ),
    );
    // A key opens only routes of its own project.
    let foreign = dispatch(
        CreateKey {
            request: edge::CreateKey {
                request: RequestId::new(),
                name: "theirs".parse()?,
                grant: KeyGrant {
                    routes: ["web".parse()?].into(),
                    ..KeyGrant::default()
                },
            },
        },
        &mut world.core,
    );
    assert_eq!(
        foreign.err().map(|error| error.category()),
        Some(Category::NotFound)
    );
    Ok(())
}
