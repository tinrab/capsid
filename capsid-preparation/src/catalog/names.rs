use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use capsid_core::throttle::Every;
use capsid_error::Result;
use capsid_image_catalog::LocalName;
use capsid_model::{
    image::{NameKey, NamedImage, Preparation, State},
    worker::CleanupState,
};
use capsid_store::ControllerStore;

use crate::catalog::Controller;

const SYNC_INTERVAL: Duration = Duration::from_millis(250);

// Keeps the image names of the leader's catalog and of the cluster's store the
// same. A controller works from its own catalog, and one that starts to lead
// first takes over what the last leader published.
pub(crate) struct NameSync {
    due: Every,

    led_since: Option<Instant>,

    // The names that this lead has seen in both, so one that is missing in the
    // catalog was removed here.
    known: BTreeSet<NameKey>,
}

impl Default for NameSync {
    fn default() -> Self {
        Self {
            due: Every::new(SYNC_INTERVAL),
            led_since: None,
            known: BTreeSet::new(),
        }
    }
}

impl Controller {
    pub fn sync_names(&mut self, store: &mut ControllerStore) -> Result<()> {
        if self.names.due.due() {
            self.reconcile_names(store)?;
        }
        Ok(())
    }

    pub(crate) fn reconcile_names(&mut self, store: &mut ControllerStore) -> Result<()> {
        let led_since = store.commits().led_since();
        if self.names.led_since != led_since {
            self.names.led_since = led_since;
            self.names.known.clear();
        }

        let mut shared: BTreeMap<NameKey, NamedImage> = store
            .list_named_images()?
            .into_iter()
            .map(|named| (named.key.clone(), named))
            .collect();
        let mut put = Vec::new();
        for local in self.catalog.list_names::<Preparation>()? {
            let known = self.names.known.contains(&local.key);
            match shared.remove(&local.key) {
                Some(named) if same(&local, &named) => {
                    self.names.known.insert(local.key.clone());
                    if !local.published {
                        self.catalog.mark_published(&local.key)?;
                    }
                }
                // Another leader changed or removed it meanwhile.
                Some(named) if !known && local.published => {
                    shared.insert(named.key.clone(), named);
                }
                // A removed project takes its names with it.
                None if !store.project_exists(local.key.project)? => {
                    self.names.known.remove(&local.key);
                    self.catalog.delete_name(&local.key)?;
                }
                None if !known && local.published => self.catalog.delete_name(&local.key)?,
                // New here, so it replaces what is in the store once it is ready.
                _ => put.extend(finished(local)),
            }
        }

        let mut removed = Vec::new();
        for (key, mut named) in shared {
            if self.names.known.remove(&key) {
                removed.push(key);
            } else if self.root.image(&named.image).manifest().try_exists()? {
                // What the builder left is on the controller that ran it.
                named.preparation.cleanup = CleanupState::ResourcesRemoved;
                self.catalog.adopt_name(&named)?;
                self.names.known.insert(key);
            }
        }

        store.update_named_images(&put, &removed)?;
        for named in put {
            self.catalog.mark_published(&named.key)?;
            self.names.known.insert(named.key);
        }
        Ok(())
    }
}

fn same(local: &LocalName<Preparation>, named: &NamedImage) -> bool {
    local.record.id == named.preparation.id && local.share == named.share
}

fn finished(local: LocalName<Preparation>) -> Option<NamedImage> {
    let State::Ready { image, .. } = &local.record.state else {
        return None;
    };
    Some(NamedImage {
        key: local.key,
        share: local.share,
        cache_key: local.cache_key,
        image: image.id.clone(),
        preparation: local.record,
    })
}
