use capsid_model::price;

use super::*;
use crate::control::metrics;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let sampled = UnixMillis::now();
    world
        .core
        .store
        .sample_usage(sampled, &Default::default())?;
    world
        .core
        .store
        .sample_usage(sampled.after(60_000), &Default::default())?;
    let scope = world.core.store.scope();
    world.core.store.set_scope(Scope::Project(world.a.id));
    let metered = dispatch(
        usage::Totals {
            query: Default::default(),
        },
        &mut world.core,
    )?;
    world.core.store.set_scope(scope);
    assert!(!metered.is_empty(), "project A accrued no usage");
    cases.empty(
        &[route::USAGE],
        dispatch(
            usage::Totals {
                query: Default::default(),
            },
            &mut world.core,
        ),
    )?;
    cases.empty(
        &[route::USAGE_EXPORT],
        dispatch(usage::Exported { after: None }, &mut world.core).map(|export| export.buckets),
    )?;
    let other = world.a.path.clone();
    cases.empty(
        &[route::PROJECT_METRICS],
        dispatch(metrics::Measure, &mut world.core).map(|measures| {
            let projects = measures.projects.into_iter().map(|of| of.project);
            let functions = measures.functions.into_iter().map(|of| of.project);
            let routes = measures.routes.into_iter().map(|of| of.project);
            projects
                .chain(functions)
                .chain(routes)
                .filter(|project| *project == other)
                .collect::<Vec<_>>()
        }),
    )?;
    let named = Some(world.a.path.clone());
    cases.hidden(
        &[route::PRICES],
        dispatch(
            usage::Prices {
                caller: world.caller.clone(),
                project: named.clone(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PRICES],
        dispatch(
            usage::SetPrices {
                caller: world.caller.clone(),
                request: price::SetRequest {
                    project: named,
                    from: None,
                    prices: Vec::new(),
                },
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_usage_read_as_missing() -> Result {
    check(cases)
}
