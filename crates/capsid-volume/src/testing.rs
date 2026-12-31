use capsid_model::{
    AttemptId, NodeId, ProjectId, RequestId, VolumeId,
    testing::valid_name,
    volume::{Filesystem, Spec, State, Volume},
};

pub(crate) fn volume() -> Volume {
    Volume {
        created_by: None,
        project: ProjectId::DEFAULT,
        source: None,
        moving: None,
        move_error: None,
        owner: None,
        spare: false,
        backup: None,
        backups: None,
        worker: NodeId::new(),
        id: VolumeId::new(),
        attempt: AttemptId::new(),
        request_id: RequestId::new(),
        spec: Spec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        growing: None,
        nearly_full: false,
        replaced: false,
        state: State::Creating,
    }
}
