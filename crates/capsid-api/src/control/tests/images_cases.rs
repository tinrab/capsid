use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let list = dispatch(images::List, &mut world.core)?;
    assert!(list.requests.is_empty());
    cases.empty(&[route::IMAGES], Ok(list.images))?;
    for image in [
        "local".to_owned(),
        image_id('a').to_string(),
        image_id('b').to_string(),
    ] {
        cases.hidden(
            &[route::IMAGE, route::IMAGE_ARCHIVE, route::IMAGE_PUSHES],
            dispatch(
                images::Get {
                    image: image.clone(),
                },
                &mut world.core,
            ),
        );
        let request = TagRequest {
            request_id: RequestId::new(),
            image,
            name: "taken".into(),
        };
        cases.hidden(
            &[route::IMAGE_TAGS],
            dispatch(images::Tag { request }, &mut world.core),
        );
    }

    cases.hidden(
        &[route::IMAGE_HISTORY],
        dispatch(
            images::History {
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
                request: ShareRequest {
                    name: "local".into(),
                    share: project::Share::Subtree,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_ROLLBACKS],
        dispatch(
            images::Rollback {
                request: ImageRollbackRequest {
                    request_id: RequestId::new(),
                    image: "local".into(),
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_REMOVALS],
        dispatch(
            images::Remove {
                request: ImageRemoveRequest {
                    image: "local".into(),
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_STEP],
        dispatch(
            images::GetStep {
                key: world.step.clone(),
            },
            &mut world.core,
        ),
    );
    let pruned = dispatch(
        images::Prune {
            request: PruneRequest { unused_for_ms: 0 },
        },
        &mut world.core,
    );
    cases.empty(
        &[route::IMAGE_PRUNES],
        pruned.map(|removed| removed.versions),
    )?;
    cases.hidden(
        &[route::IMAGE_REQUEST],
        dispatch(
            images::Status {
                id: world.pull.request_id,
            },
            &mut world.core,
        ),
    );
    cases.refused(
        &[route::IMAGE_REQUESTS],
        dispatch(
            images::Start {
                request: world.pull.clone(),
            },
            &mut world.core,
        ),
    );
    cases.empty(
        &[route::IMAGE_BUILDS],
        dispatch(image_builds::List, &mut world.core),
    )?;
    cases.hidden(
        &[route::IMAGE_BUILD],
        dispatch(
            image_builds::Get {
                id: world.build.id(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::IMAGE_BUILD_CANCEL],
        dispatch(
            image_builds::Cancel {
                id: world.build.id(),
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
