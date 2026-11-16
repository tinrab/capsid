use std::{
    ops::Deref,
    path::{Path, PathBuf},
};

use crate::domain::AttemptId;

pub trait StateLayout {
    fn attempts(&self) -> PathBuf;

    fn attempt(&self, id: AttemptId) -> AttemptDir;

    fn membership(&self) -> PathBuf;

    fn worker_db(&self) -> PathBuf;

    fn controller_db(&self) -> PathBuf;

    fn enrollment_pending(&self) -> PathBuf;

    fn renewal_pending(&self) -> PathBuf;

    fn recovery_pending(&self) -> PathBuf;

    fn recovery_marker(&self) -> PathBuf;
}

impl StateLayout for Path {
    fn attempts(&self) -> PathBuf {
        self.join("attempts")
    }

    fn attempt(&self, id: AttemptId) -> AttemptDir {
        AttemptDir(self.attempts().join(id.to_string()))
    }

    fn membership(&self) -> PathBuf {
        self.join("membership.json")
    }

    fn worker_db(&self) -> PathBuf {
        self.join("worker.db")
    }

    fn controller_db(&self) -> PathBuf {
        self.join("controller.db")
    }

    fn enrollment_pending(&self) -> PathBuf {
        self.join("enrollment.pending.json")
    }

    fn renewal_pending(&self) -> PathBuf {
        self.join("renewal.pending.json")
    }

    fn recovery_pending(&self) -> PathBuf {
        self.join("recovery.pending.json")
    }

    fn recovery_marker(&self) -> PathBuf {
        self.join("recovery.json")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptDir(PathBuf);

impl AttemptDir {
    pub fn status(&self) -> PathBuf {
        self.0.join("status.json")
    }

    pub fn supervisor(&self) -> PathBuf {
        self.0.join("supervisor.json")
    }

    pub fn stop(&self) -> PathBuf {
        self.0.join("stop.json")
    }

    pub fn lock(&self) -> PathBuf {
        self.0.join("supervisor.lock")
    }

    pub fn checkpoint_intent(&self) -> PathBuf {
        self.0.join("checkpoint.json")
    }

    pub fn checkpoint_handled(&self) -> PathBuf {
        self.0.join("checkpoint-handled.json")
    }

    pub fn checkpoint_failure(&self) -> PathBuf {
        self.0.join("checkpoint-error.json")
    }

    pub fn network_cleanup_failure(&self) -> PathBuf {
        self.0.join("network-cleanup-error.json")
    }

    pub fn launch_intent(&self) -> PathBuf {
        self.0.join("launch.intent")
    }

    pub fn network(&self) -> PathBuf {
        self.0.join("network.json")
    }

    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }
}

impl Deref for AttemptDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for AttemptDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl From<AttemptDir> for PathBuf {
    fn from(directory: AttemptDir) -> Self {
        directory.0
    }
}
