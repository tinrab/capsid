use std::sync::Arc;

use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

use crate::{
    Error, Result,
    config::{StreamClass, Validated},
};

pub(crate) struct Permits {
    _stream: OwnedSemaphorePermit,
    _bulk: Option<OwnedSemaphorePermit>,
}

#[derive(Clone)]
pub(crate) struct Pools {
    applications: Arc<Semaphore>,
    management: Arc<Semaphore>,
    bulk: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
    application_limit: usize,
    management_limit: usize,
}

impl Pools {
    pub(crate) fn new(config: &Validated) -> Self {
        let limits = &config.config.limits;
        let management = if config.config.management.is_some() {
            limits.management_streams
        } else {
            0
        };
        let reserved = if config.config.has_priority() {
            limits.management_reserved
        } else {
            0
        };
        Self {
            applications: Arc::new(Semaphore::new(limits.streams)),
            management: Arc::new(Semaphore::new(management)),
            bulk: Arc::new(Semaphore::new(management.saturating_sub(reserved))),
            waiting: Arc::new(Semaphore::new(management)),
            application_limit: limits.streams,
            management_limit: management,
        }
    }

    pub(crate) fn active(&self) -> usize {
        self.application_limit - self.applications.available_permits() + self.management_limit
            - self.management.available_permits()
    }

    pub(crate) fn waiting(&self) -> usize {
        self.management_limit - self.waiting.available_permits()
    }

    pub(crate) fn try_acquire(&self, class: StreamClass) -> Result<Permits> {
        let bulk = match class {
            StreamClass::Bulk => Some(
                Arc::clone(&self.bulk)
                    .try_acquire_owned()
                    .map_err(|_| Error::Overloaded)?,
            ),
            StreamClass::Application | StreamClass::Priority => None,
        };
        let pool = match class {
            StreamClass::Application => &self.applications,
            StreamClass::Bulk | StreamClass::Priority => &self.management,
        };
        let stream = Arc::clone(pool)
            .try_acquire_owned()
            .map_err(|_| Error::Overloaded)?;
        Ok(Permits {
            _stream: stream,
            _bulk: bulk,
        })
    }

    pub(crate) async fn priority(&self, deadline: Instant) -> Result<Permits> {
        let _waiting = Arc::clone(&self.waiting)
            .try_acquire_owned()
            .map_err(|_| Error::Overloaded)?;
        let stream =
            tokio::time::timeout_at(deadline, Arc::clone(&self.management).acquire_owned())
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Closed)?;
        Ok(Permits {
            _stream: stream,
            _bulk: None,
        })
    }
}
