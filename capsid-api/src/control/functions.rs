use capsid_artifact::payload;
use capsid_attachment::Target;
use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_guest_gateway::children::stream_target;
use capsid_model::{
    CallId, FunctionId, RequestId, Valid,
    access::{Action, Object, ObjectKind, Verb},
    function::{
        Answer, AnswersRequest, Call, CancelRequest, DeployRequest, Function, Inspection, KeptPart,
        Part, PartRequest, RollbackRequest, ScaleRequest, SendRequest, StreamPage, StreamRequest,
        SubmitRequest, Submitted, Summary,
    },
};
use capsid_store::Readable;
use capsid_worker as worker;
use capsid_workload::functions::{self, Step};

use crate::{control::secrets::require_no_restart, tokens::Caller};

pub(crate) struct Deploy {
    pub request: DeployRequest,
}

impl Request for Deploy {
    type Reply = Function;

    fn run(self, context: Context<'_>) -> Result<Function> {
        let mut request = self.request;
        context
            .store
            .resolve_private_network(&mut request.spec.launch)?;
        let request = Valid::create(request)?;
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

pub(crate) struct Scale {
    pub target: String,

    pub request: ScaleRequest,
}

impl Request for Scale {
    type Reply = Function;

    fn run(self, context: Context<'_>) -> Result<Function> {
        Ok(context
            .store
            .scale_function(&self.target, &self.request, context.wall)?)
    }
}

pub(crate) struct Rollback {
    pub target: String,

    pub request: RollbackRequest,
}

impl Request for Rollback {
    type Reply = Function;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Function> {
        Ok(context.store.rollback_function(
            self.request.request_id,
            &self.target,
            self.request.revision,
            context.wall,
        )?)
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

// A function that the caller may call, and which of its calls it may see.
pub(crate) struct Find {
    pub caller: Caller,

    pub target: String,
}

pub(crate) struct Found {
    pub function: FunctionId,

    pub readable: Readable,
}

impl Request for Find {
    type Reply = Found;

    fn run(self, context: Context<'_>) -> Result<Found> {
        let function = context.store.find_callable_function(&self.target)?;
        let output = Action::new(ObjectKind::Function, Verb::Output);
        let object = Object {
            kind: ObjectKind::Function,
            id: function.id.to_string(),
        };
        let caller = &self.caller;
        let (store, now) = (&*context.store, context.wall);
        let readable = if caller.holds(store, output, &object, Some(function.project), now)? {
            Readable::All
        } else {
            match caller.acting() {
                Some(project)
                    if project != function.project && caller.holds_here(store, output, now)? =>
                {
                    Readable::From(project)
                }
                _ => Readable::Own(caller.principal.clone()),
            }
        };
        Ok(Found {
            function: function.id,
            readable,
        })
    }
}

pub(crate) struct Answers {
    pub function: FunctionId,

    pub request: AnswersRequest,

    pub readable: Readable,
}

impl Request for Answers {
    type Reply = Vec<Answer>;

    fn run(self, context: Context<'_>) -> Result<Vec<Answer>> {
        functions::answers(
            context.root,
            context.store,
            self.function,
            &self.request,
            &self.readable,
            context.wall,
        )
    }
}

pub(crate) struct Follow {
    pub function: FunctionId,

    pub request: StreamRequest,

    pub readable: Readable,
}

pub(crate) enum Followed {
    Page(StreamPage),

    Worker(Target),
}

impl Request for Follow {
    type Reply = Followed;

    fn run(self, context: Context<'_>) -> Result<Followed> {
        let step = functions::follow(
            context.root,
            context.store,
            self.function,
            &self.request,
            &self.readable,
            context.wall,
        )?;
        Ok(match step {
            Step::Page(page) => Followed::Page(page),
            Step::Worker(place) => Followed::Worker(stream_target(
                context.root,
                context.store,
                place,
                context.wall,
            )?),
        })
    }
}

pub(crate) struct KeepPart {
    pub part: Part,
}

impl Request for KeepPart {
    type Reply = KeptPart;

    fn run(self, context: Context<'_>) -> Result<KeptPart> {
        payload::keep_part(context.root, &self.part)
    }
}

pub(crate) struct ResultPart {
    pub function: FunctionId,

    pub request: PartRequest,

    pub readable: Readable,
}

impl Request for ResultPart {
    type Reply = Part;

    fn run(self, context: Context<'_>) -> Result<Part> {
        functions::result_part(
            context.root,
            context.store,
            self.function,
            &self.request,
            &self.readable,
        )
    }
}

pub(crate) struct Cancel {
    pub function: FunctionId,

    pub request: CancelRequest,

    pub readable: Readable,
}

impl Request for Cancel {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        let request = Valid::create(self.request)?;
        Ok(context.store.cancel_calls(
            self.function,
            &request.calls,
            &self.readable,
            context.wall,
        )?)
    }
}

pub(crate) struct Send {
    pub function: FunctionId,

    pub request: SendRequest,

    pub readable: Readable,
}

impl Request for Send {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        functions::send(
            context.root,
            context.store,
            self.function,
            self.request,
            &self.readable,
            context.wall,
        )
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
