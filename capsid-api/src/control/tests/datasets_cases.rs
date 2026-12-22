use std::collections::BTreeMap;

use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let core = &mut world.core;
    let target = || world.dataset.id.to_string();
    let manifest = || Manifest {
        entries: BTreeMap::from([("data".to_owned(), Entry::Directory)]),
    };
    cases.empty(&[route::DATASETS], dispatch(datasets::List, core))?;
    // A Nix layer reads its archives from a dataset it inspects first.
    cases.hidden(
        &[route::DATASET, route::NIX_LAYERS],
        dispatch(datasets::Get { target: target() }, core),
    );
    let share = datasets::Share {
        target: target(),
        request: dataset::ShareRequest { shared: true },
    };
    cases.hidden(&[route::DATASET_SHARE], dispatch(share, core));
    let remove = datasets::Remove {
        target: target(),
        request: dataset::RemoveRequest { version: None },
    };
    cases.hidden(&[route::DATASET_REMOVE], dispatch(remove, core));
    let check = datasets::Check {
        target: target(),
        manifest: manifest(),
    };
    cases.hidden(&[route::DATASET_MISSING], dispatch(check, core));
    cases.hidden(
        &[route::DATASET_FILES, route::DATASET_VERSIONS],
        dispatch(datasets::Find { target: target() }, core),
    );
    let publish = datasets::Publish {
        request_id: RequestId::new(),
        dataset: world.dataset.id,
        manifest: manifest(),
    };
    cases.hidden(&[route::DATASET_VERSIONS], dispatch(publish, core));
    Ok(())
}
