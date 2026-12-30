use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    RequestId, Valid,
    script::{
        DeployRequest, HostSettings, HostStatus, Inspection, RollbackRequest, Script, Version,
    },
};
use capsid_store::ScriptSource;

pub(crate) struct Deploy {
    pub request: DeployRequest,
}

impl Request for Deploy {
    type Reply = Version;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Version> {
        let request = self.request;
        if let Some(version) = context.store.replay_script_deploy(
            request.request_id,
            &request.spec,
            &request.modules,
        )? {
            return Ok(version);
        }

        let spec = Valid::create(request.spec)?;
        // A host resolves the secrets each time it loads the version, so a
        // deploy checks now that they exist in the project.
        context.store.check_secret_bindings(spec.secrets.values())?;
        Ok(context
            .store
            .deploy_script(request.request_id, spec, request.modules, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Script>;

    fn run(self, context: Context<'_>) -> Result<Vec<Script>> {
        Ok(context.store.list_scripts()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_script(self.target.as_str())?)
    }
}

pub(crate) struct Rollback {
    pub target: String,

    pub request: RollbackRequest,
}

impl Request for Rollback {
    type Reply = Script;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Script> {
        Ok(context.store.rollback_script(
            self.request.request_id,
            &self.target,
            self.request.version,
            context.wall,
        )?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Script;

    fn run(self, context: Context<'_>) -> Result<Script> {
        Ok(context.store.remove_script(&self.target)?)
    }
}

pub(crate) struct Host;

impl Request for Host {
    type Reply = HostStatus;

    fn run(self, context: Context<'_>) -> Result<HostStatus> {
        Ok(context.store.script_host()?)
    }
}

pub(crate) struct SetHost {
    pub settings: HostSettings,
}

impl Request for SetHost {
    type Reply = HostStatus;

    fn run(self, context: Context<'_>) -> Result<HostStatus> {
        let mut settings = self.settings;
        context.store.resolve_egress(&mut settings.egress, None)?;
        let settings = Valid::create(settings)?;
        Ok(context.store.set_script_host(settings)?)
    }
}

// The spec and modules of a version a push sends to a registry.
pub(crate) struct Source {
    pub target: String,

    pub version: Option<u64>,
}

impl Request for Source {
    type Reply = ScriptSource;

    fn run(self, context: Context<'_>) -> Result<ScriptSource> {
        Ok(context.store.script_source(&self.target, self.version)?)
    }
}
