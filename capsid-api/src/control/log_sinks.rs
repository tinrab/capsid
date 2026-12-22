use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    Valid,
    logs::{Sink, SinkStatus},
};

pub(crate) struct Get;

impl Request for Get {
    type Reply = SinkStatus;

    fn run(self, context: Context<'_>) -> Result<SinkStatus> {
        Ok(context.store.inspect_log_sink()?)
    }
}

pub(crate) struct Set {
    pub sink: Option<Sink>,
}

impl Request for Set {
    type Reply = SinkStatus;

    fn run(self, context: Context<'_>) -> Result<SinkStatus> {
        let sink = self.sink.map(Valid::create).transpose()?;
        context.store.put_log_sink(sink)?;
        Ok(context.store.inspect_log_sink()?)
    }
}
