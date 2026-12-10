use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    CallId, FunctionId, Validate as _,
    function::{
        Answer, AnswersRequest, Call, CancelRequest, DeployRequest, Function, Inspection,
        SubmitRequest, Submitted, Summary,
    },
};
use capsid_worker as worker;
use capsid_workload::functions;

use crate::control::secrets::require_no_restart;

pub(crate) struct Deploy {
    pub request: DeployRequest,
}

impl Request for Deploy {
    type Reply = Function;

    fn run(self, context: Context<'_>) -> Result<Function> {
        let request = self.request;
        request.validate()?;
        let secrets = &request.spec.launch.secrets;
        require_no_restart(secrets)?;
        context.store.check_bindings(secrets)?;
        let (manifest, sandbox) = context.resolve_prepared(&request.spec.run())?;
        worker::validate_image(context.root, &sandbox)?;
        Ok(context
            .store
            .deploy_function(&request, manifest, sandbox, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Summary>;

    fn run(self, context: Context<'_>) -> Result<Vec<Summary>> {
        Ok(context.store.summarize_functions()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_function(&self.target)?)
    }
}

pub(crate) struct Renew {
    pub target: String,
}

impl Request for Renew {
    type Reply = Function;

    fn run(self, context: Context<'_>) -> Result<Function> {
        Ok(context.store.renew_function(&self.target, context.wall)?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Function;

    fn run(self, context: Context<'_>) -> Result<Function> {
        Ok(context.store.remove_function(&self.target, context.wall)?)
    }
}

pub(crate) struct Submit {
    pub target: String,

    pub request: SubmitRequest,
}

impl Request for Submit {
    type Reply = Submitted;

    fn run(self, context: Context<'_>) -> Result<Submitted> {
        functions::submit(
            context.root,
            context.store,
            &self.target,
            self.request,
            context.wall,
        )
    }
}

pub(crate) struct Find {
    pub target: String,
}

impl Request for Find {
    type Reply = FunctionId;

    fn run(self, context: Context<'_>) -> Result<FunctionId> {
        Ok(context.store.find_function(&self.target)?.id)
    }
}

pub(crate) struct Answers {
    pub function: FunctionId,

    pub request: AnswersRequest,
}

impl Request for Answers {
    type Reply = Vec<Answer>;

    fn run(self, context: Context<'_>) -> Result<Vec<Answer>> {
        functions::answers(
            context.root,
            context.store,
            self.function,
            &self.request,
            context.wall,
        )
    }
}

pub(crate) struct Cancel {
    pub target: String,

    pub request: CancelRequest,
}

impl Request for Cancel {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        self.request.validate()?;
        let function = context.store.find_function(&self.target)?.id;
        Ok(context
            .store
            .cancel_calls(function, &self.request.calls, context.wall)?)
    }
}

pub(crate) struct GetCall {
    pub call: CallId,
}

impl Request for GetCall {
    type Reply = Call;

    fn run(self, context: Context<'_>) -> Result<Call> {
        Ok(context.store.find_call(self.call)?)
    }
}
