use capsid_core::units::mib;
use capsid_database::{Result, StoreError, target::Target};
use capsid_model::{
    ProjectId, Valid, VolumeId,
    time::UnixMillis,
    volume::{GrowRequest, State, Volume},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore,
        volumes::{
            self,
            catalog::{Receipt, admit_size, replayed},
            update_volume,
        },
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

// What the file of a volume takes of its worker's disk once it has grown.
pub(crate) fn missing_bytes(volume: &Volume) -> u64 {
    mib(volume.spec.size_mib).saturating_sub(mib(volume.file_mib()))
}

// Gives a volume at least `size_mib`.
pub(crate) fn grow(
    connection: &Connection,
    home: Option<ProjectId>,
    mut volume: Volume,
    size_mib: u64,
    now: UnixMillis,
) -> Result<Volume> {
    if size_mib > volume.spec.size_mib {
        let added = size_mib - volume.spec.size_mib;
        admit_size(connection, home, volume.project, added)?;
        volume.grow(size_mib);
        update_volume(connection, &volume, now)?;
    }
    Ok(volume)
}

fn grown(
    connection: &Connection,
    scope: Scope,
    target: &Target<VolumeId>,
    request: &GrowRequest,
) -> Result<Option<Volume>> {
    replayed(connection, scope, request.request_id, |old| match old {
        Receipt::Grow {
            target: original,
            request: old,
            volume,
        } => (target.matches(&volume, &original) && old == *request).then_some(volume),
        _ => None,
    })
}

impl ControllerStore {
    // What an earlier try of this request did, for a caller that would look
    // for room otherwise.
    pub fn replay_grow_volume(
        &self,
        target: impl Into<Target<VolumeId>>,
        request: &GrowRequest,
    ) -> Result<Option<Volume>> {
        grown(&self.connection, self.scope, &target.into(), request)
    }

    pub fn grow_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: Valid<GrowRequest>,
        now: UnixMillis,
    ) -> Result<Volume> {
        let target = target.into();
        let request = request.into_inner();
        let tx = self.connection.write()?;
        if let Some(volume) = grown(&tx, self.scope, &target, &request)? {
            return Ok(volume);
        }

        let volume = named::find_named::<Volume>(&tx, self.scope, &target)?;
        if volume.state != State::Ready {
            return Err(StoreError::conflict("only a ready volume can grow"));
        }

        if request.size_mib < volume.spec.size_mib {
            return Err(StoreError::invalid(format!(
                "volume {} has {} MiB, and volumes don't shrink",
                volume.spec.name, volume.spec.size_mib
            )));
        }

        let volume = grow(&tx, self.home, volume, request.size_mib, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Grow {
                target: target.to_string(),
                request,
                volume: volume.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(volume)
    }

    // Records how far a worker has come with a volume, whose size it may know
    // to be larger than this state does after a restore.
    pub(crate) fn observe_volume_size(&mut self, reported: &Volume, now: UnixMillis) -> Result<()> {
        let mut volume = volumes::find(&self.connection, reported.id)?;
        if reported.spec.size_mib < volume.spec.size_mib
            || reported.spec.size_mib == volume.spec.size_mib && reported.growing == volume.growing
        {
            return Ok(());
        }

        volume.spec.size_mib = reported.spec.size_mib;
        volume.growing.clone_from(&reported.growing);
        let tx = self.connection.write()?;
        update_volume(&tx, &volume, now)?;
        tx.commit()?;
        Ok(())
    }
}
