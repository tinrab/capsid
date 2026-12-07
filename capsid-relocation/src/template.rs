use std::{
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_model::{
    Category,
    template::{Manifest, State, Template},
};
use capsid_protocol::reason;
use capsid_template::files;

const CAPTURE_INTERVAL: Duration = Duration::from_secs(1);

struct Work {
    record: Template,
    handle: JoinHandle<Result<Manifest>>,
}

pub struct Controller {
    active: Option<Work>,
    last_start: Option<Instant>,
}

impl Controller {
    pub fn new() -> Self {
        Self {
            active: None,
            last_start: None,
        }
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        if self
            .active
            .as_ref()
            .is_some_and(|work| work.handle.is_finished())
        {
            self.finish_capture(context)?;
        }

        for record in context.store.list_template_operations()? {
            if self
                .active
                .as_ref()
                .is_some_and(|work| work.record.id == record.id)
            {
                continue;
            }
            match record.state {
                State::Creating
                    if self.active.is_none()
                        && self.last_start.is_none_or(|last| {
                            context.now.duration_since(last) >= CAPTURE_INTERVAL
                        }) =>
                {
                    self.start_capture(context, record)?;
                }
                State::Deleting => delete(context, &record)?,
                _ => {}
            }
        }
        Ok(())
    }

    fn finish_capture(&mut self, context: &mut Context<'_>) -> Result<()> {
        let work = self
            .active
            .take()
            .ok_or_else(|| Error::internal("template capture handle disappeared"))?;
        let outcome = work
            .handle
            .join()
            .map_err(|_| Error::internal("template capture thread panicked"))?;
        let current = context.store.find_template(work.record.id)?;
        if current.state != State::Creating {
            return Ok(());
        }

        let mut next = current.clone();
        match outcome {
            // The template stays Creating, so the next poll captures it again.
            Err(error) if error.is_infrastructure() => return Err(error),
            Ok(manifest) => {
                next.manifest = Some(manifest);
                next.state = State::Ready;
                next.blocked = None;
            }
            Err(error) if error.category() == Category::Busy => {
                next.blocked = Some(reason::of(&error));
            }
            Err(error) => {
                next.state = State::Failed {
                    reason: reason::of(&error),
                };
                next.blocked = None;
            }
        }

        context.store.observe_template(&current, &next)?;
        Ok(())
    }

    fn start_capture(&mut self, context: &mut Context<'_>, record: Template) -> Result<()> {
        let instance = context.store.find_instance(record.instance)?;
        // The worker that ran the source captures it and uploads the files.
        if instance.worker.is_some() {
            return Ok(());
        }

        self.last_start = Some(context.now);
        if instance.attempt != record.source_attempt
            || !context.worker.instance_terminated(&instance)?
        {
            return Ok(());
        }

        let root = context.root.to_owned();
        let captured = record.clone();
        self.active = Some(Work {
            record,
            handle: thread::spawn(move || files::capture(&root, &captured)),
        });
        Ok(())
    }
}

impl Default for Controller {
    fn default() -> Self {
        Self::new()
    }
}

fn delete(context: &mut Context<'_>, record: &Template) -> Result<()> {
    let inspection = context.store.inspect_template(record.id)?;
    let mut next = record.clone();
    if inspection.consumers.is_empty()
        && inspection.workload_consumers.is_empty()
        && inspection.pool_consumers.is_empty()
        && inspection.durable_consumers.is_empty()
    {
        match files::remove(context.root, record.id) {
            Ok(()) => {
                next.state = State::Deleted;
                next.manifest = None;
                next.blocked = None;
            }
            Err(error) => next.blocked = Some(reason::of(&error)),
        }
    } else {
        next.blocked =
            Some("waiting for accepted run, workload revision, or instance references".into());
    }

    if next != *record {
        context.store.observe_template(record, &next)?;
    }
    Ok(())
}
