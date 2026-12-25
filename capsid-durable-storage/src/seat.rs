use capsid_identity::{Purpose, Vouched};
use capsid_model::{DurableClassId, ProjectId, private_network::Seat};
use serde::{Deserialize, Serialize};

use crate::{replica::Request, shard::object_name};

// What the worker that holds a key's seat may write to a key-fenced shard: the
// key's object, at the key's generation. The leader vouches for it, since the
// replicas' routes name no seats.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySeat {
    pub class: DurableClassId,

    pub project: ProjectId,

    pub key: String,

    pub generation: u64,
}

impl Vouched for KeySeat {
    const PURPOSE: Purpose = Purpose::DurableSeat;
}

impl KeySeat {
    pub fn of(seat: &Seat) -> Self {
        Self {
            class: seat.class,
            project: seat.project,
            key: seat.key.clone(),
            generation: seat.generation,
        }
    }

    // Whether `request`, in a shard of `project`, is about the key's object,
    // and writes it at no other generation.
    pub(crate) fn covers(&self, project: ProjectId, request: &Request) -> bool {
        self.project == project
            && self.class == request.shard().0
            && request.object() == Some(object_name(&self.key))
            && request
                .writer()
                .is_none_or(|writer| writer.generation == self.generation)
    }
}
