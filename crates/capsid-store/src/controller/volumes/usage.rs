use std::collections::BTreeMap;

use capsid_database::Result;
use capsid_model::{
    NodeId, VolumeId,
    time::UnixMillis,
    volume::{Usage, Volume},
};

use crate::{
    controller::{ControllerStore, volumes::update_volume},
    named,
};

// A volume counts as nearly full from here on, until it has more room again.
const NEARLY_FULL_PERCENT: u64 = 90;

const ROOM_AGAIN_PERCENT: u64 = 85;

impl ControllerStore {
    pub fn volume_usage(&self, volume: &Volume) -> Option<Usage> {
        self.commits().loads().volume(volume.worker, volume.id)
    }

    // Takes in how full the volumes on `node` are.
    pub fn report_volume_usage(
        &mut self,
        node: NodeId,
        reported: &BTreeMap<VolumeId, Usage>,
        now: UnixMillis,
    ) -> Result<()> {
        if reported.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for (id, usage) in reported {
            // The controllers may have forgotten a volume that is gone.
            let Some(mut volume) = named::get_id::<Volume>(&tx, id)? else {
                continue;
            };
            let percent = usage.filesystem.percent();
            let nearly_full = percent >= NEARLY_FULL_PERCENT
                || volume.nearly_full && percent >= ROOM_AGAIN_PERCENT;
            if volume.worker == node && volume.nearly_full != nearly_full {
                volume.nearly_full = nearly_full;
                update_volume(&tx, &volume, now)?;
            }
        }

        tx.commit()?;
        self.commits()
            .loads()
            .record_volumes(node, reported.clone());
        Ok(())
    }
}
