//! One bounded capture thread. The controller retains all lifecycle authority.

use std::{
    io,
    path::{Path, PathBuf},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use super::{Manifest, Record, State, files};
use crate::{store::ControllerStore, worker::Worker};

struct Work {
    record: Record,
    handle: JoinHandle<io::Result<Manifest>>,
}

pub(crate) struct Jobs {
    active: Option<Work>,
    last_start: Option<Instant>,
}
impl Jobs {
    pub(crate) fn new() -> Self {
        Self {
            active: None,
            last_start: None,
        }
    }

    pub(crate) fn poll(
        &mut self,
        root: &Path,
        store: &mut ControllerStore,
        worker: &Worker,
    ) -> io::Result<()> {
        if self
            .active
            .as_ref()
            .is_some_and(|work| work.handle.is_finished())
        {
            let work = self
                .active
                .take()
                .ok_or_else(|| io::Error::other("template capture handle disappeared"))?;
            let outcome = work
                .handle
                .join()
                .map_err(|_| io::Error::other("template capture thread panicked"))?;
            let current = store
                .template(&work.record.id.to_string())
                .map_err(io::Error::other)?;
            if current.state == State::Creating {
                let mut next = current.clone();
                match outcome {
                    Ok(manifest) => {
                        next.manifest = Some(manifest);
                        next.state = State::Ready;
                        next.blocked = None;
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        next.blocked = Some(error.to_string().chars().take(512).collect())
                    }
                    Err(error) => {
                        next.state = State::Failed {
                            reason: error.to_string().chars().take(512).collect(),
                        };
                        next.blocked = None;
                    }
                }
                store
                    .observe_template(&current, &next)
                    .map_err(io::Error::other)?;
            }
        }
        for record in store.template_operations().map_err(io::Error::other)? {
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
                        && self
                            .last_start
                            .is_none_or(|last| last.elapsed() >= Duration::from_secs(1)) =>
                {
                    self.last_start = Some(Instant::now());
                    let instance = store
                        .get(&record.instance.to_string())
                        .map_err(io::Error::other)?;
                    if instance.attempt != record.source_attempt
                        || !worker.instance_terminated(&instance)?
                    {
                        continue;
                    }
                    let capture_root = PathBuf::from(root);
                    let captured = record.clone();
                    self.active = Some(Work {
                        record,
                        handle: thread::spawn(move || files::capture(&capture_root, &captured)),
                    });
                }
                State::Deleting => {
                    let inspection = store
                        .inspect_template(&record.id.to_string())
                        .map_err(io::Error::other)?;
                    let mut next = record.clone();
                    if inspection.consumers.is_empty()
                        && inspection.workload_consumers.is_empty()
                        && inspection.pool_consumers.is_empty()
                    {
                        match files::remove(root, record.id) {
                            Ok(()) => {
                                next.state = State::Deleted;
                                next.manifest = None;
                                next.blocked = None;
                            }
                            Err(error) => {
                                next.blocked = Some(error.to_string().chars().take(512).collect())
                            }
                        }
                    } else {
                        next.blocked = Some(
                            "waiting for accepted run, workload revision, or instance references"
                                .into(),
                        );
                    }
                    if next != record {
                        store
                            .observe_template(&record, &next)
                            .map_err(io::Error::other)?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}
