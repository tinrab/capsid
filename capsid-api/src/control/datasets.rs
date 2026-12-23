use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    DatasetId, RequestId, Valid,
    dataset::{
        CreateRequest, Dataset, Inspection, Manifest, Missing, RemoveRequest, ShareRequest, Version,
    },
};

pub(crate) struct Create {
    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Dataset;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Dataset> {
        let CreateRequest { request_id, name } = self.request;
        Ok(context
            .store
            .create_dataset(request_id, &name, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Dataset>;

    fn run(self, context: Context<'_>) -> Result<Vec<Dataset>> {
        Ok(context.store.list_datasets()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_dataset(&self.target)?)
    }
}

pub(crate) struct Share {
    pub target: String,

    pub request: ShareRequest,
}

impl Request for Share {
    type Reply = Dataset;

    fn run(self, context: Context<'_>) -> Result<Dataset> {
        Ok(context
            .store
            .share_dataset(&self.target, self.request.shared)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = Dataset;

    fn run(self, context: Context<'_>) -> Result<Dataset> {
        Ok(context
            .store
            .remove_dataset(&self.target, self.request.version)?)
    }
}

// Whether a version of these files would fit, before any of them is sent.
pub(crate) struct Check {
    pub target: String,

    pub manifest: Manifest,
}

pub(crate) struct Checked {
    pub dataset: Dataset,

    pub manifest: Valid<Manifest>,
}

impl Request for Check {
    type Reply = Checked;

    fn run(self, context: Context<'_>) -> Result<Checked> {
        let manifest = Valid::create(self.manifest)?;
        let dataset = context.store.find_dataset(&self.target)?;
        context.store.check_dataset_version(&dataset, &manifest)?;
        Ok(Checked { dataset, manifest })
    }
}

pub(crate) struct Find {
    pub target: String,
}

impl Request for Find {
    type Reply = Dataset;

    fn run(self, context: Context<'_>) -> Result<Dataset> {
        Ok(context.store.find_dataset(&self.target)?)
    }
}

pub(crate) struct Receive {
    pub target: String,

    pub file: Missing,
}

pub(crate) struct Admitted {
    pub dataset: Dataset,

    // The most that the project may have in files here.
    pub most: Option<u64>,
}

impl Request for Receive {
    type Reply = Admitted;

    fn run(self, context: Context<'_>) -> Result<Admitted> {
        let dataset = context.store.find_dataset(&self.target)?;
        let most = context.store.admit_dataset_file(&dataset, &self.file)?;
        Ok(Admitted { dataset, most })
    }
}

pub(crate) struct Publish {
    pub request_id: RequestId,

    pub dataset: DatasetId,

    pub manifest: Manifest,
}

impl Request for Publish {
    type Reply = Version;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Version> {
        Ok(context.store.publish_dataset(
            self.request_id,
            self.dataset,
            &self.manifest,
            context.wall,
        )?)
    }
}
