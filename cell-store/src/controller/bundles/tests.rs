use cell_model::bundle::Bundle;
use cell_protocol::ContentDigest;

use crate::{
    StoreError,
    testing::{self, Result},
};

#[test]
fn test_pushed_bundles_are_recorded_once_and_removed_by_id() -> Result {
    let mut store = testing::store()?;
    let bundle = Bundle {
        id: ContentDigest::of(b"code"),
        size_bytes: 42,
    };
    store.record_bundle(&bundle)?;
    store.record_bundle(&bundle)?;
    assert_eq!(store.list_bundles()?, vec![bundle.clone()]);

    store.remove_bundle(&bundle.id)?;
    assert!(store.list_bundles()?.is_empty());
    assert!(matches!(
        store.remove_bundle(&bundle.id),
        Err(StoreError::NotFound { .. })
    ));
    Ok(())
}
