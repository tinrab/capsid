use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let sampled = UnixMillis::now();
    world.core.store.sample_usage(sampled)?;
    world.core.store.sample_usage(sampled.after(60_000))?;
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
    Ok(())
}

#[test]
fn test_another_projects_usage_read_as_missing() -> Result {
    check(cases)
}
