use std::{
    fs::File,
    io::{self, Write},
    ops::Deref,
    path::{Path, PathBuf},
};

use capsid_model::{
    AttemptId, BackupId, CheckpointId, DiskStagingId, InstanceId, PreparationId, VolumeId,
    WorkloadId, image::ConversionKey, logs::LogStream,
};
use capsid_protocol::ContentDigest;

pub const IMAGE_MANIFEST: &str = "prepared.json";

// The manifest that names the files of a transferred folder.
pub const MANIFEST: &str = "manifest.json";

// Marks a folder that a worker fetched from its controller, which only the
// worker's sweep may remove.
pub const FETCHED: &str = "fetched";

// A volume's backing file, in its own directory and in a transferred copy.
const VOLUME_DATA: &str = "data.ext4";

pub trait StateLayout {
    fn daemon_lock(&self) -> PathBuf;

    fn attempts(&self) -> PathBuf;

    fn attempt(&self, id: AttemptId) -> AttemptDir;

    fn instances(&self) -> PathBuf;

    fn instance(&self, id: InstanceId) -> InstanceDir;

    fn jails(&self) -> PathBuf;

    fn firecracker_jails(&self) -> PathBuf;

    fn jail(&self, attempt: AttemptId) -> PathBuf;

    fn membership(&self) -> PathBuf;

    fn worker_db(&self) -> PathBuf;

    fn controller_db(&self) -> PathBuf;

    fn pulls_db(&self) -> PathBuf;

    fn prunes_db(&self) -> PathBuf;

    fn images_db(&self) -> PathBuf;

    fn cache(&self) -> PathBuf;

    fn cache_config(&self) -> PathBuf;

    fn cache_lock(&self) -> PathBuf;

    fn cache_leases(&self) -> PathBuf;

    fn artifacts(&self) -> PathBuf;

    fn artifact(&self, digest: &ContentDigest) -> PathBuf;

    fn imports(&self) -> PathBuf;

    fn bundles(&self) -> PathBuf;

    fn bundle(&self, digest: &ContentDigest) -> PathBuf;

    fn images(&self) -> PathBuf;

    fn image(&self, id: &ContentDigest) -> ImageDir;

    fn docker_images(&self) -> PathBuf;

    fn docker_gpus_lock(&self) -> PathBuf;

    fn conversions(&self) -> PathBuf;

    fn conversion(&self, key: &ConversionKey) -> PathBuf;

    fn preparations(&self) -> PathBuf;

    fn preparation(&self, id: PreparationId) -> PreparationDir;

    fn publishers(&self) -> PathBuf;

    fn publisher(&self, id: WorkloadId) -> PublisherDir;

    fn volumes(&self) -> PathBuf;

    fn volume(&self, id: VolumeId) -> VolumeDir;

    fn volume_exports(&self) -> PathBuf;

    fn volume_export(&self, id: VolumeId) -> VolumeExportDir;

    fn volume_backups(&self) -> PathBuf;

    fn volume_backup(&self, id: BackupId) -> VolumeExportDir;

    fn checkpoints(&self) -> PathBuf;

    fn checkpoint_lock(&self) -> PathBuf;

    fn checkpoint(&self, id: CheckpointId) -> CheckpointDir;

    fn snapshots(&self) -> PathBuf;

    fn disk_leases(&self) -> PathBuf;

    fn disk_lease_owners(&self) -> PathBuf;

    fn management(&self) -> PathBuf;

    fn management_attempt(&self, id: AttemptId) -> PathBuf;

    fn management_garbage(&self) -> PathBuf;

    fn management_job(&self, id: AttemptId) -> PathBuf;

    fn gvisor_probes(&self) -> PathBuf;

    fn private_networks(&self) -> PathBuf;

    // The private routes a worker's controller compiled for it.
    fn private_routes(&self) -> PathBuf;

    fn network_protection(&self) -> PathBuf;

    fn network_protection_lock(&self) -> PathBuf;

    fn faults(&self) -> PathBuf;

    fn fault(&self, name: &str) -> PathBuf;

    fn enrollment_pending(&self) -> PathBuf;

    fn renewal_pending(&self) -> PathBuf;

    fn recovery_pending(&self) -> PathBuf;

    fn recovery_marker(&self) -> PathBuf;

    fn cluster(&self) -> PathBuf;

    fn cluster_identity(&self) -> PathBuf;

    fn cluster_bootstrap(&self) -> PathBuf;

    fn cluster_bootstrap_lock(&self) -> PathBuf;

    fn controller_endpoints(&self) -> PathBuf;

    fn worker_connectivity(&self) -> PathBuf;

    fn agent_status(&self) -> PathBuf;

    fn peer(&self) -> PathBuf;

    fn peer_identity(&self) -> PathBuf;

    fn peer_config(&self) -> PathBuf;

    fn peer_binding(&self) -> PathBuf;

    fn peer_binding_pending(&self) -> PathBuf;

    fn peer_binding_request(&self) -> PathBuf;

    fn peer_activation(&self) -> PathBuf;

    fn proxy_definition(&self) -> PathBuf;

    fn proxy_status(&self) -> PathBuf;

    fn proxy_route(&self) -> PathBuf;

    fn relay_definition(&self) -> PathBuf;

    fn relay_status(&self) -> PathBuf;

    fn egress_socket(&self) -> PathBuf;

    fn private_socket(&self) -> PathBuf;
}

impl StateLayout for Path {
    fn daemon_lock(&self) -> PathBuf {
        self.join("daemon.lock")
    }

    fn attempts(&self) -> PathBuf {
        self.join("attempts")
    }

    fn attempt(&self, id: AttemptId) -> AttemptDir {
        AttemptDir(self.attempts().join(id.to_string()))
    }

    fn instances(&self) -> PathBuf {
        self.join("instances")
    }

    fn instance(&self, id: InstanceId) -> InstanceDir {
        InstanceDir(self.instances().join(id.to_string()))
    }

    fn jails(&self) -> PathBuf {
        self.join("jails")
    }

    // The jailer places each chroot under `<chroot base>/<binary name>/<id>`.
    fn firecracker_jails(&self) -> PathBuf {
        self.jails().join("firecracker")
    }

    fn jail(&self, attempt: AttemptId) -> PathBuf {
        self.firecracker_jails().join(attempt.to_string())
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
        self.cache().join("prunes.db")
    }

    fn images_db(&self) -> PathBuf {
        self.join("images.db")
    }

    fn cache(&self) -> PathBuf {
        self.join("cache")
    }

    fn cache_config(&self) -> PathBuf {
        self.cache().join("config.json")
    }

    fn cache_lock(&self) -> PathBuf {
        self.cache().join("budget.lock")
    }

    fn cache_leases(&self) -> PathBuf {
        self.cache().join("leases")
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

    fn docker_images(&self) -> PathBuf {
        self.join("docker-images")
    }

    fn docker_gpus_lock(&self) -> PathBuf {
        self.join("docker-gpus.lock")
    }

    fn conversions(&self) -> PathBuf {
        self.join("conversions")
    }

    fn conversion(&self, key: &ConversionKey) -> PathBuf {
        self.conversions().join(key.hex())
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

    fn volumes(&self) -> PathBuf {
        self.join("volumes")
    }

    fn volume(&self, id: VolumeId) -> VolumeDir {
        VolumeDir(self.volumes().join(id.to_string()))
    }

    fn volume_exports(&self) -> PathBuf {
        self.join("volume-exports")
    }

    fn volume_export(&self, id: VolumeId) -> VolumeExportDir {
        VolumeExportDir(self.volume_exports().join(id.to_string()))
    }

    fn volume_backups(&self) -> PathBuf {
        self.join("volume-backups")
    }

    fn volume_backup(&self, id: BackupId) -> VolumeExportDir {
        VolumeExportDir(self.volume_backups().join(id.to_string()))
    }

    fn checkpoints(&self) -> PathBuf {
        self.join("checkpoints")
    }

    fn checkpoint_lock(&self) -> PathBuf {
        self.join("checkpoints.lock")
    }

    fn checkpoint(&self, id: CheckpointId) -> CheckpointDir {
        CheckpointDir(self.checkpoints().join(id.to_string()))
    }

    fn snapshots(&self) -> PathBuf {
        self.join("snapshots")
    }

    fn disk_leases(&self) -> PathBuf {
        self.join("disk-leases")
    }

    fn disk_lease_owners(&self) -> PathBuf {
        self.disk_leases().join("owners")
    }

    fn management(&self) -> PathBuf {
        self.join("management")
    }

    fn management_attempt(&self, id: AttemptId) -> PathBuf {
        self.management().join(id.to_string())
    }

    fn management_garbage(&self) -> PathBuf {
        self.join("management-gc")
    }

    fn management_job(&self, id: AttemptId) -> PathBuf {
        self.management_attempt(id).join("job.json")
    }

    fn gvisor_probes(&self) -> PathBuf {
        self.join("gvisor-probe")
    }

    fn private_networks(&self) -> PathBuf {
        self.join("private-networks.json")
    }

    fn private_routes(&self) -> PathBuf {
        self.join("private-routes.json")
    }

    fn network_protection(&self) -> PathBuf {
        self.join("network-protected.json")
    }

    fn network_protection_lock(&self) -> PathBuf {
        self.join("network-protected.lock")
    }

    fn faults(&self) -> PathBuf {
        self.join("faults")
    }

    fn fault(&self, name: &str) -> PathBuf {
        self.faults().join(name)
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

    fn cluster(&self) -> PathBuf {
        self.join("cluster")
    }

    fn cluster_identity(&self) -> PathBuf {
        self.cluster().join("identity.json")
    }

    fn cluster_bootstrap(&self) -> PathBuf {
        self.cluster().join("bootstrap.json")
    }

    fn cluster_bootstrap_lock(&self) -> PathBuf {
        self.cluster().join("bootstrap.lock")
    }

    fn controller_endpoints(&self) -> PathBuf {
        self.join("controllers.json")
    }

    fn worker_connectivity(&self) -> PathBuf {
        self.join("worker-connectivity.json")
    }

    fn agent_status(&self) -> PathBuf {
        self.join("agent-status.json")
    }

    fn peer(&self) -> PathBuf {
        self.join("peer")
    }

    fn peer_identity(&self) -> PathBuf {
        self.peer().join("identity.json")
    }

    fn peer_config(&self) -> PathBuf {
        self.peer().join("config.json")
    }

    fn peer_binding(&self) -> PathBuf {
        self.join("peer-binding.json")
    }

    fn peer_binding_pending(&self) -> PathBuf {
        self.join("peer-binding.pending.json")
    }

    fn peer_binding_request(&self) -> PathBuf {
        self.join("peer-binding.request.json")
    }

    fn peer_activation(&self) -> PathBuf {
        self.join("peer-activation.json")
    }

    fn proxy_definition(&self) -> PathBuf {
        self.join("proxy-definition.json")
    }

    fn proxy_status(&self) -> PathBuf {
        self.join("proxy-status.json")
    }

    fn proxy_route(&self) -> PathBuf {
        self.join("proxy-route.json")
    }

    fn relay_definition(&self) -> PathBuf {
        self.join("relay-definition.json")
    }

    fn relay_status(&self) -> PathBuf {
        self.join("relay-status.json")
    }

    fn egress_socket(&self) -> PathBuf {
        self.join("egress.sock")
    }

    fn private_socket(&self) -> PathBuf {
        self.join("private.sock")
    }
}

// Records durably that a supervisor was asked to start, before it is, so
// recovery knows the start may have happened; the supervisor must claim the
// work before it creates anything.
fn write_launch_intent(directory: &Path, path: &Path) -> io::Result<()> {
    let mut file = match File::options().write(true).create_new(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
        Err(error) => return Err(error),
    };
    file.write_all(b"a supervisor was requested\n")?;
    file.sync_all()?;
    File::open(directory)?.sync_all()
}

// Each directory type is a path that only `StateLayout` builds.
macro_rules! directory {
    ($($name:ident),+ $(,)?) => {$(
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name(PathBuf);

        impl Deref for $name {
            type Target = Path;

            fn deref(&self) -> &Path {
                &self.0
            }
        }

        impl AsRef<Path> for $name {
            fn as_ref(&self) -> &Path {
                &self.0
            }
        }

        impl From<$name> for PathBuf {
            fn from(directory: $name) -> Self {
                directory.0
            }
        }
    )+};
}

directory!(
    AttemptDir,
    InstanceDir,
    ImageDir,
    PreparationDir,
    PublisherDir,
    VolumeDir,
    VolumeExportDir,
    CheckpointDir,
);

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

    pub fn proxy_stop(&self) -> PathBuf {
        self.0.join("proxy-stop.json")
    }

    pub fn dns_log(&self) -> PathBuf {
        self.0.join("dns-log.json")
    }

    pub fn gateway_log(&self) -> PathBuf {
        self.0.join("private-gateway-log.json")
    }

    pub fn proxy_log(&self) -> PathBuf {
        self.0.join("proxy-log.json")
    }

    pub fn launch_intent(&self) -> PathBuf {
        self.0.join("launch.intent")
    }

    pub fn write_launch_intent(&self) -> io::Result<()> {
        write_launch_intent(&self.0, &self.launch_intent())
    }

    pub fn network(&self) -> PathBuf {
        self.0.join("network.json")
    }

    pub fn result(&self) -> PathBuf {
        self.0.join("result")
    }

    // The pool controller writes a pool lease's deadline here, and the
    // attempt's supervisor reads it.
    pub fn pool_deadline(&self) -> PathBuf {
        self.0.join("pool-lease.json")
    }

    pub fn startup(&self) -> PathBuf {
        self.0.join("startup.json")
    }

    pub fn log(&self, stream: LogStream) -> PathBuf {
        self.0.join(stream.file_name())
    }

    // The VM root of an unjailed attempt; a jailed one lives in its jail.
    pub fn vm(&self) -> PathBuf {
        self.0.join("vm")
    }
}

impl InstanceDir {
    pub fn private_disk(&self) -> PathBuf {
        self.0.join("private.ext4")
    }

    pub fn private_staging(&self, id: DiskStagingId) -> PathBuf {
        self.0.join(format!("private-{id}.ext4.tmp"))
    }

    pub fn channel(&self) -> PathBuf {
        self.0.join("channel")
    }

    // A host-runtime instance's files: its image unpacked, with what the
    // instance changed, kept across attempts.
    pub fn host_root(&self) -> PathBuf {
        self.0.join("root")
    }

    // Where the image is unpacked before it becomes the root.
    pub fn host_root_staging(&self) -> PathBuf {
        self.0.join("root.tmp")
    }

    // The guest agent's own state on the host runtime, outside the root.
    pub fn host_data(&self) -> PathBuf {
        self.0.join("data")
    }
}

impl ImageDir {
    pub fn manifest(&self) -> PathBuf {
        self.0.join(IMAGE_MANIFEST)
    }
}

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

    pub fn write_launch_intent(&self) -> io::Result<()> {
        write_launch_intent(&self.0, &self.launch_intent())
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

    pub fn ingress_route(&self, attempt: AttemptId) -> PathBuf {
        self.ingress().join(format!("{attempt}.json"))
    }
}

impl VolumeDir {
    pub fn config(&self) -> PathBuf {
        self.0.join("config.json")
    }

    pub fn data(&self) -> PathBuf {
        self.0.join(VOLUME_DATA)
    }

    pub fn failed(&self) -> PathBuf {
        self.0.join("failed.json")
    }

    pub fn prepared(&self) -> PathBuf {
        self.0.join("prepared.json")
    }

    pub fn ready(&self) -> PathBuf {
        self.0.join("ready.json")
    }

    // Where the provisioner formats a new backing file.
    pub fn staging(&self) -> PathBuf {
        self.0.join("staging.ext4")
    }

    // Where a backup's data is cloned before it becomes the backing file.
    pub fn restore_staging(&self) -> PathBuf {
        self.0.join("restore.ext4")
    }

    // Where imported data is published before it becomes the backing file.
    pub fn import(&self) -> PathBuf {
        self.0.join("import")
    }

    pub fn worker(&self) -> PathBuf {
        self.0.join("worker.json")
    }
}

// A transferred copy of a volume's data: a move's export or a backup.
impl VolumeExportDir {
    pub fn manifest(&self) -> PathBuf {
        self.0.join(MANIFEST)
    }

    pub fn data(&self) -> PathBuf {
        self.0.join(VOLUME_DATA)
    }
}

impl CheckpointDir {
    pub fn manifest(&self) -> PathBuf {
        self.0.join(MANIFEST)
    }

    pub fn fetched(&self) -> PathBuf {
        self.0.join(FETCHED)
    }
}
