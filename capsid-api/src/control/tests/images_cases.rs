use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(
        &[route::IMAGE_CATALOG],
        dispatch(images::List, &mut world.core),
    )?;
    cases.hidden(
        &[route::IMAGE],
        dispatch(
            images::Get {
                name: "local".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_SHARES],
        dispatch(
            images::Share {
                caller: world.caller.clone(),
                name: "local".into(),
                share: project::Share::Subtree,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_ARCHIVE],
        dispatch(
            images::Archive {
                name: "local".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_PUSHES],
        dispatch(
            images::Push {
                name: "local".into(),
                reference: "registry.example/team/app:1".parse()?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_PREPARATION],
        dispatch(
            images::GetPreparation {
                id: world.preparation.id,
            },
            &mut world.core,
        ),
    );
    cases.refused(
        &[route::IMAGE_IMPORTS],
        dispatch(
            images::Import {
                request: world.import.clone(),
                transfer: TransferId::new(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_PULL],
        dispatch(
            images::PullStatus {
                request_id: world.pull.request_id,
            },
            &mut world.core,
        ),
    );
    cases.refused(
        &[route::IMAGE_PULLS],
        dispatch(
            images::Pull {
                request: PullRequest {
                    project: Some(world.b.id),
                    ..world.pull.clone()
                },
            },
            &mut world.core,
        ),
    );
    cases.empty(&[route::BUNDLES], dispatch(bundles::List, &mut world.core))?;
    cases.hidden(
        &[route::BUNDLE_REMOVE],
        dispatch(
            bundles::Remove {
                id: world.bundle.id.clone(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::BUNDLE_PUSHES],
        dispatch(
            bundles::Held {
                id: world.bundle.id.clone(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_images_and_bundles_read_as_missing() -> Result {
    check(cases)
}
