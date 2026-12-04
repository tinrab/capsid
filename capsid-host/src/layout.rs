use std::{
    ops::Deref,
    path::{Path, PathBuf},
};

use capsid_model::{AttemptId, PreparationId, WorkloadId};
use capsid_protocol::ContentDigest;

pub const IMAGE_MANIFEST: &str = "prepared.json";

pub trait StateLayout {
    fn attempts(&self) -> PathBuf;

    fn attempt(&self, id: AttemptId) -> AttemptDir;

    fn membership(&self) -> PathBuf;

    fn worker_db(&self) -> PathBuf;

    fn controller_db(&self) -> PathBuf;

    fn pulls_db(&self) -> PathBuf;

    fn prunes_db(&self) -> PathBuf;

    fn images_db(&self) -> PathBuf;

    fn artifacts(&self) -> PathBuf;

    fn artifact(&self, digest: &ContentDigest) -> PathBuf;

    fn imports(&self) -> PathBuf;

    fn bundles(&self) -> PathBuf;

    fn bundle(&self, digest: &ContentDigest) -> PathBuf;

    fn images(&self) -> PathBuf;

    fn image(&self, id: &ContentDigest) -> ImageDir;

    fn conversions(&self) -> PathBuf;

    fn conversion(&self, key: &str) -> PathBuf;

    fn preparations(&self) -> PathBuf;

    fn preparation(&self, id: PreparationId) -> PreparationDir;

    fn publishers(&self) -> PathBuf;

    fn publisher(&self, id: WorkloadId) -> PublisherDir;

    fn enrollment_pending(&self) -> PathBuf;

    fn renewal_pending(&self) -> PathBuf;

    fn recovery_pending(&self) -> PathBuf;

    fn recovery_marker(&self) -> PathBuf;

    fn cluster_directory(&self) -> PathBuf;

    fn cluster_identity(&self) -> PathBuf;

    fn cluster_bootstrap(&self) -> PathBuf;

    fn cluster_bootstrap_lock(&self) -> PathBuf;

    fn controller_endpoints(&self) -> PathBuf;

    fn worker_connectivity(&self) -> PathBuf;

    fn peer_directory(&self) -> PathBuf;

    fn peer_config(&self) -> PathBuf;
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

    fn pulls_db(&self) -> PathBuf {
        self.join("pulls.db")
    }

    fn prunes_db(&self) -> PathBuf {
        self.join("cache").join("prunes.db")
    }

    fn images_db(&self) -> PathBuf {
        self.join("images.db")
    }

    fn artifacts(&self) -> PathBuf {
        self.join("artifacts")
    }

    fn artifact(&self, digest: &ContentDigest) -> PathBuf {
        self.artifacts().join(digest.hex())
    }

    fn imports(&self) -> PathBuf {
        self.join("imports")
    }

    fn bundles(&self) -> PathBuf {
        self.join("bundles")
    }

    fn bundle(&self, digest: &ContentDigest) -> PathBuf {
        self.bundles().join(digest.hex())
    }

    fn images(&self) -> PathBuf {
        self.join("images")
    }

    fn image(&self, id: &ContentDigest) -> ImageDir {
        ImageDir(self.images().join(id.hex()))
    }

    fn conversions(&self) -> PathBuf {
        self.join("conversions")
    }

    fn conversion(&self, key: &str) -> PathBuf {
        self.conversions().join(key)
    }

    fn preparations(&self) -> PathBuf {
        self.join("preparations")
    }

    fn preparation(&self, id: PreparationId) -> PreparationDir {
        PreparationDir(self.preparations().join(id.to_string()))
    }

    fn publishers(&self) -> PathBuf {
        self.join("publishers")
    }

    fn publisher(&self, id: WorkloadId) -> PublisherDir {
        PublisherDir(self.publishers().join(id.to_string()))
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

    fn cluster_directory(&self) -> PathBuf {
        self.join("cluster")
    }

    fn cluster_identity(&self) -> PathBuf {
        self.cluster_directory().join("identity.json")
    }

    fn cluster_bootstrap(&self) -> PathBuf {
        self.cluster_directory().join("bootstrap.json")
    }

    fn cluster_bootstrap_lock(&self) -> PathBuf {
        self.cluster_directory().join("bootstrap.lock")
    }

    fn controller_endpoints(&self) -> PathBuf {
        self.join("controllers.json")
    }

    fn worker_connectivity(&self) -> PathBuf {
        self.join("worker-connectivity.json")
    }

    fn peer_directory(&self) -> PathBuf {
        self.join("peer")
    }

    fn peer_config(&self) -> PathBuf {
        self.peer_directory().join("config.json")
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

    pub fn result(&self) -> PathBuf {
        self.0.join("result")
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageDir(PathBuf);

impl ImageDir {
    pub fn manifest(&self) -> PathBuf {
        self.0.join(IMAGE_MANIFEST)
    }
}

impl Deref for ImageDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for ImageDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparationDir(PathBuf);

impl PreparationDir {
    pub fn config(&self) -> PathBuf {
        self.0.join("config.json")
    }

    pub fn status(&self) -> PathBuf {
        self.0.join("status.json")
    }

    pub fn guard(&self) -> PathBuf {
        self.0.join("guard.json")
    }

    pub fn lock(&self) -> PathBuf {
        self.0.join("supervisor.lock")
    }

    pub fn launch_intent(&self) -> PathBuf {
        self.0.join("launch.intent")
    }

    pub fn serial(&self) -> PathBuf {
        self.0.join("serial.json")
    }

    pub fn input(&self) -> PathBuf {
        self.0.join("input")
    }

    pub fn layout(&self) -> PathBuf {
        self.0.join("layout")
    }

    pub fn vm(&self) -> PathBuf {
        self.0.join("vm")
    }
}

impl Deref for PreparationDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for PreparationDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublisherDir(PathBuf);

impl PublisherDir {
    pub fn config(&self) -> PathBuf {
        self.0.join("config.json")
    }

    pub fn status(&self) -> PathBuf {
        self.0.join("status.json")
    }

    pub fn lock(&self) -> PathBuf {
        self.0.join("serve.lock")
    }

    pub fn stop(&self) -> PathBuf {
        self.0.join("stop.json")
    }

    pub fn route(&self) -> PathBuf {
        self.0.join("route.json")
    }

    pub fn http_policy(&self) -> PathBuf {
        self.0.join("http-policy.json")
    }

    pub fn ingress(&self) -> PathBuf {
        self.0.join("ingress")
    }
}

impl Deref for PublisherDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for PublisherDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}
