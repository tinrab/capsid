use capsid_authority::Authority;
use capsid_core::{testing::Result, units::KIB};
use capsid_host::StateRoot;
use capsid_model::{
    Instance, RequestId, Valid, VolumeMount,
    time::UnixMillis,
    volume::{self, Filesystem},
    workspace::{
        self, Access, AttachRequest, Attachment, CreateRequest, MountState, Quota, Workspace,
    },
};

use crate::{
    ControllerStore, GrantReport,
    testing::{new_instance, node, spec, valid_name},
};

pub struct Fixture {
    pub root: tempfile::TempDir,

    pub store: ControllerStore,

    pub storage: Instance,

    pub client: Instance,

    pub workspace: Workspace,
}

impl Fixture {
    pub fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&Authority::isolated(
            &StateRoot::new(root.path()).controller_db(),
        )?)?;
        let volume = store.create_volume(
            RequestId::new(),
            Valid::create(volume::Spec {
                runtime: Default::default(),
                name: valid_name("shared"),
                size_mib: 128,
                uid: 0,
                gid: 0,
                filesystem: Filesystem::Ext4Quota,
            })?,
            node(),
            UnixMillis::now(),
        )?;
        store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
        let mut storage = spec("storage");
        storage.mounts.push(VolumeMount {
            volume: volume.id,
            target: workspace::STORAGE_TARGET.into(),
            read_only: false,
        });
        let storage = store
            .create_instance(new_instance(RequestId::new(), storage))?
            .instance;
        let client = store
            .create_instance(new_instance(RequestId::new(), spec("parent")))?
            .instance;
        let workspace = store.create_workspace(
            Valid::create(CreateRequest {
                request_id: RequestId::new(),
                name: valid_name("shared"),
                storage: storage.id.to_string(),
                quota: Quota {
                    bytes: 64 * KIB,
                    inodes: 32,
                },
            })?,
            UnixMillis::now(),
        )?;
        store.observe_workspace_ready(workspace.id, storage.attempt, UnixMillis::now())?;
        Ok(Self {
            root,
            store,
            storage,
            client,
            workspace,
        })
    }

    pub fn input(&self, access: Access) -> Result<AttachRequest> {
        Ok(AttachRequest {
            request_id: RequestId::new(),
            instance: self.client.id.to_string(),
            expected_attempt: self.client.attempt,
            target: "/workspaces/result".into(),
            access,
        })
    }

    pub fn mount(&mut self) -> Result<Attachment> {
        let value = self.store.attach_workspace(
            "shared",
            Valid::create(self.input(Access::ReadWrite)?)?,
            UnixMillis::now(),
        )?;
        let storage = self.storage.attempt;
        assert!(
            self.store
                .begin_workspace_grant(value.id, value.execution.id, storage)?
        );
        assert!(self.store.observe_workspace_grant(
            value.id,
            value.execution.id,
            storage,
            GrantReport::Active
        )?);
        assert!(
            self.store
                .begin_workspace_mount(value.id, value.execution.id)?
        );
        assert!(self.store.observe_workspace_mount(
            value.id,
            value.execution.id,
            value.execution.attempt,
            MountState::Mounted,
            None
        )?);
        Ok(self.store.find_workspace_attachment(value.id)?)
    }
}
