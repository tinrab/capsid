use std::{
    ffi::OsString,
    fs::File,
    io::{self, Write},
    ops::Deref,
    path::{Path, PathBuf},
};

use capsid_core::{
    files::private_directory,
    lock_file::{FileLock, try_lock_file},
};
use capsid_model::{
    AttemptId, CheckpointId, DiskStagingId, DurableClassId, InstanceId, ProjectId, ShardId,
    VolumeId, WorkloadId, logs::LogStream,
};
use capsid_protocol::ContentDigest;

use crate::error::Result;

// The manifest that names the files of a transferred folder.
pub const MANIFEST: &str = "manifest.json";

// Marks a folder that a worker fetched from its controller, which only the
// worker's sweep may remove.
pub const FETCHED: &str = "fetched";

// Where `capsid install` records what it did on a host.
pub const HOST_RECORD: &str = "/etc/capsid/host.json";

// A volume's backing file, in its own directory and in a transferred copy.
const VOLUME_DATA: &str = "data.ext4";

// Each directory type is a path that only `StateRoot` builds, with one method
// per file or directory it holds; methods that take arguments or return
// another directory type are written beside it.
macro_rules! directory {
    ($(
        $name:ident { $($entry:ident = $file:expr;)* }
    )+) => {$(
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name(PathBuf);

        impl $name {
            $(
                pub fn $entry(&self) -> PathBuf {
                    self.0.join($file)
                }
            )*
        }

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

directory! {
    StateRoot {
        daemon_lock = "daemon.lock";
        attempts = "attempts";
        instances = "instances";
        jails = "jails";
        membership = "membership.json";
        worker_db = "worker.db";
        controller_db = "controller.db";
        // The files of a controller that take the place of the ones here: while
        // they are written, once they are whole, and while they move in.
        controller_staging = ".controller-staging";
        controller_ready = ".controller-ready";
        controller_placing = ".controller-placing";
        // The manifests, configurations, and layers of every image, on a
        // controller.
        image_blobs = "image-blobs";
        image_blobs_lock = "image-blobs.lock";
        // The digests of what no controller has a copy of.
        unheld = "unheld.json";
        // Image archives that people uploaded, one directory for each project.
        imports = "imports";
        // What pushes and pulls of the API work with, which goes with the daemon.
        scratch = "scratch";
        // Pulls, imports, and builders of disks, one directory each, which
        // start over with the daemon.
        image_work = "image-work";
        // What a worker keeps of images: blobs, disks, and the kernels and
        // runtime disks that its VMs booted.
        artifacts = "artifacts";
        image_options = "images.json";
        images_lock = "images.lock";
        bundles = "bundles";
        // Versioned datasets, one directory for each project.
        datasets = "datasets";
        // New versions that sandboxes here wrote, until a controller has them.
        dataset_outputs = "dataset-outputs";
        dataset_options = "datasets.json";
        // The blobs that objects of buckets name, one directory for each project.
        buckets = "buckets";
        payloads = "payloads";
        // The images that this worker has, one directory each, which counts as
        // used when it was last modified.
        images = "images";
        docker_images = "docker-images";
        // The NVIDIA driver's libraries, one directory for each version.
        gpu_drivers = "gpu-drivers";
        withdrawn_gpus = "withdrawn-gpus.json";
        // Images unpacked for gVisor, one directory each.
        gvisor_images = "gvisor-images";
        // Where the daemon finds out on start whether gVisor can save a
        // sandbox.
        gvisor_trial = "gvisor-trial";
        // A mark for each instance whose files were made, kept apart from them.
        stored_instances = "stored-instances";
        publishers = "publishers";
        volumes = "volumes";
        volume_exports = "volume-exports";
        volume_backups = "volume-backups";
        // What a worker puts aside of a volume while it sends a backup.
        backup_capture = "backup-capture";
        checkpoints = "checkpoints";
        checkpoint_lock = "checkpoints.lock";
        checkpoint_promises = "checkpoint-promises";
        // The plaintext of checkpoints that restores here map, one directory
        // each, shared by every sandbox started from it.
        opened = "opened";
        // The storage of durables: a directory for each class, with one for
        // each shard this worker keeps.
        durables = "durables";
        // The entries of the ledgers' shards this worker keeps, a directory each.
        ledgers = "ledgers";
        // The shards of each ledger that this worker follows, a file each.
        followed_ledgers = "followed-ledgers";
        // The attempts that run on only while the leader hears from this worker.
        attempt_leases = "attempt-leases.json";
        // Until when what runs here may fall asleep before the host goes down, and
        // what the leader says of it.
        leaving = "leaving.json";
        leaving_answer = "leaving-answer.json";
        storage_options = "storage.json";
        snapshots = "snapshots";
        disk_leases = "disk-leases";
        management = "management";
        management_garbage = "management-gc";
        private_networks = "private-networks.json";
        // The private routes a worker's controller compiled for it.
        private_routes = "private-routes.json";
        edge_share = "edge.json";
        // The certificates an edge got from the leader, one file each.
        edge_certificates = "edge-certificates";
        // What the helper of shared addresses gives its daemons and did to the
        // host.
        edge_address = "edge-address";
        network_protection = "network-protected.json";
        network_protection_lock = "network-protected.lock";
        faults = "faults";
        enrollment_pending = "enrollment.pending.json";
        renewal_pending = "renewal.pending.json";
        recovery_pending = "recovery.pending.json";
        recovery_marker = "recovery.json";
        controller_endpoints = "controllers.json";
        worker_connectivity = "worker-connectivity.json";
        agent_status = "agent-status.json";
        // The guest bundles this worker had, whose checkpoints it still
        // restores.
        guest_bundles = "guest-bundles.json";
        peer_binding = "peer-binding.json";
        peer_binding_pending = "peer-binding.pending.json";
        peer_binding_request = "peer-binding.request.json";
        peer_activation = "peer-activation.json";
        proxy_definition = "proxy-definition.json";
        proxy_status = "proxy-status.json";
        proxy_route = "proxy-route.json";
        relay_definition = "relay-definition.json";
        relay_status = "relay-status.json";
        egress_socket = "egress.sock";
        private_socket = "private.sock";
        ingress_socket = "ingress.sock";
    }

    ClusterDir {
        identity = "identity.json";
        // The controller's own certificates and their key.
        credentials = "credentials.json";
        bootstrap_lock = "bootstrap.lock";
        socket = "control.sock";
    }

    PeerDir {
        identity = "identity.json";
        config = "config.json";
    }

    AttemptDir {
        status = "status.json";
        supervisor = "supervisor.json";
        stop = "stop.json";
        lock = "supervisor.lock";
        checkpoint_intent = "checkpoint.json";
        checkpoint_handled = "checkpoint-handled.json";
        checkpoint_failure = "checkpoint-error.json";
        checkpoint_captured = "checkpoint-captured.json";
        network_log = "network-log.json";
        uplink_log = "uplink-log.json";
        // The authority that the guest has to trust for its gateway, which the
        // network helper got from the leader.
        gateway_certificate = "gateway-certificate.pem";
        launch_intent = "launch.intent";
        network = "network.json";
        result = "result";
        startup = "startup.json";
        // How far the attempt's output was sent to a log sink.
        log_export = "log-export.json";
        // When a sandbox that may sleep was last busy, as the guest told.
        busy = "busy.json";
        // Asks the supervisor to have the guest drop its page cache.
        drop_cache = "drop-cache.json";
        // A stop that waits for the guest's answer, which the supervisor tells
        // the guest of.
        handover = "handover.json";
        // A fault the worker asks the supervisor to apply to the attempt.
        fault = "fault.json";
        // The sealed files of its last checkpoint, for the next one to share with
        // once the checkpoint is gone.
        baseline = "baseline";
        // The VM root of a confined attempt; a jailed one lives in its jail.
        vm = "vm";
        // The mount points and configuration of a gVisor attempt.
        gvisor = "gvisor";
    }

    InstanceDir {
        private_disk = "private.ext4";
        channel = "channel";
        calls = "calls.sock";
        // A host-runtime instance's files: its image unpacked, with what the
        // instance changed, kept across attempts.
        host_root = "root";
        // Where the image is unpacked before it becomes the root.
        host_root_staging = "root.tmp";
        // The guest agent's own state on the host runtime, outside the root.
        host_data = "data";
        // What a confined gVisor instance wrote, kept across attempts; a
        // jailed one has a private disk.
        writable = "writable";
    }

    ImageDir {
        record = "image.json";
        // Names the disk that this worker's builder made of it.
        disk = "disk.json";
    }

    ImageWorkDir {
        request = "request.json";
        result = "result.json";
        // An OCI layout, with the blobs that are new.
        layout = "layout";
        input = "input";
        serial = "serial.json";
        vm = "vm";
    }

    PublisherDir {
        config = "config.json";
        status = "status.json";
        lock = "serve.lock";
        stop = "stop.json";
        route = "route.json";
        admission = "admission.json";
        workers = "workers.json";
    }

    BucketsDir {
        // Complete blobs, named by their digest.
        blobs = "blobs";
        // Blobs on their way in, named by their upload.
        uploads = "uploads";
        // Copies that no longer match their digest, named by it.
        damaged = "damaged";
    }

    DatasetsDir {
        // The content of files, named by its digest.
        objects = "objects";
        // The versions whose files are all here.
        manifests = "manifests";
        // Versions laid out as directories, which sandboxes mount.
        trees = "trees";
    }

    VolumeDir {
        config = "config.json";
        data = VOLUME_DATA;
        failed = "failed.json";
        prepared = "prepared.json";
        ready = "ready.json";
        // Why the backing file could not get its new length.
        growth_failed = "growth-failed.json";
        // How full it was when a sandbox that mounts it was last asked.
        usage = "usage.json";
        // Where the provisioner formats a new backing file.
        staging = "staging.ext4";
        // Where imported data is published before it becomes the backing file.
        import = "import";
        worker = "worker.json";
    }

    // The backups of a project's volumes, which share their pieces.
    VolumeBackupsDir {
        // The pieces, named by their digest.
        objects = "objects";
        // The backups whose pieces are all here.
        manifests = "manifests";
    }

    // A transferred copy of a volume that moves.
    VolumeExportDir {
        manifest = MANIFEST;
        data = VOLUME_DATA;
    }

    CheckpointDir {
        manifest = MANIFEST;
        fetched = FETCHED;
    }

    DurableShardDir {
        // The generation the shard last accepted.
        state = "state.json";
        // The key and alarm time of each object whose alarm is set, kept
        // from commits so the shard's owner learns them without opening
        // every database.
        alarms = "alarms.json";
        // Each object's database file and the record of its last commit.
        objects = "objects";
    }
}

// One process owns a node's state directory: the daemon, enrollment, or recovery.
pub fn lock_state(root: &StateRoot) -> Result<Option<FileLock>> {
    private_directory(root)?;
    Ok(try_lock_file(&root.daemon_lock())?)
}

impl StateRoot {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }

    pub fn attempt(&self, id: AttemptId) -> AttemptDir {
        AttemptDir(self.attempts().join(id.to_string()))
    }

    pub fn instance(&self, id: InstanceId) -> InstanceDir {
        InstanceDir(self.instances().join(id.to_string()))
    }

    // Exists once the instance's own files do, so that an attempt that finds
    // them missing can tell lost files from files that were never made.
    pub fn stored_instance(&self, id: InstanceId) -> PathBuf {
        self.stored_instances().join(id.to_string())
    }

    // The jailer places each chroot under `<chroot base>/<binary name>/<id>`.
    pub fn firecracker_jails(&self) -> PathBuf {
        self.jails().join("firecracker")
    }

    pub fn jail(&self, attempt: AttemptId) -> PathBuf {
        self.firecracker_jails().join(attempt.to_string())
    }

    pub fn artifact(&self, digest: &ContentDigest) -> PathBuf {
        self.artifacts().join(digest.hex())
    }

    pub fn payload(&self, digest: &ContentDigest) -> PathBuf {
        self.payloads().join(digest.hex())
    }

    pub fn bundle(&self, digest: &ContentDigest) -> PathBuf {
        self.bundles().join(digest.hex())
    }

    pub fn buckets_of(&self, project: ProjectId) -> BucketsDir {
        BucketsDir(self.buckets().join(project.to_string()))
    }

    pub fn datasets_of(&self, project: ProjectId) -> DatasetsDir {
        DatasetsDir(self.datasets().join(project.to_string()))
    }

    // A version of a dataset as a directory, which sandboxes mount.
    pub fn dataset_tree(&self, project: ProjectId, manifest: &ContentDigest) -> PathBuf {
        self.datasets_of(project).trees().join(manifest.hex())
    }

    // A version of a dataset as a read-only disk, which VMs mount.
    pub fn dataset_disk(&self, project: ProjectId, manifest: &ContentDigest) -> PathBuf {
        self.datasets_of(project)
            .trees()
            .join(format!("{}.erofs", manifest.hex()))
    }

    pub fn image(&self, id: &ContentDigest) -> ImageDir {
        ImageDir(self.images().join(id.hex()))
    }

    pub fn image_work_of(&self, id: AttemptId) -> ImageWorkDir {
        ImageWorkDir(self.image_work().join(id.to_string()))
    }

    // An uploaded archive, which only its own project can name.
    pub fn import(&self, project: ProjectId, archive: &ContentDigest) -> PathBuf {
        self.imports().join(project.to_string()).join(archive.hex())
    }

    pub fn publisher(&self, id: WorkloadId) -> PublisherDir {
        PublisherDir(self.publishers().join(id.to_string()))
    }

    pub fn volume(&self, id: VolumeId) -> VolumeDir {
        VolumeDir(self.volumes().join(id.to_string()))
    }

    pub fn volume_export(&self, id: VolumeId) -> VolumeExportDir {
        VolumeExportDir(self.volume_exports().join(id.to_string()))
    }

    pub fn volume_backups_of(&self, project: ProjectId) -> VolumeBackupsDir {
        VolumeBackupsDir(self.volume_backups().join(project.to_string()))
    }

    pub fn checkpoint(&self, id: CheckpointId) -> CheckpointDir {
        CheckpointDir(self.checkpoints().join(id.to_string()))
    }

    pub fn ledger_shard(&self, shard: ShardId) -> PathBuf {
        self.ledgers().join(shard.to_string())
    }

    pub fn durable_class(&self, class: DurableClassId) -> PathBuf {
        self.durables().join(class.to_string())
    }

    pub fn durable_shard(&self, class: DurableClassId, shard: u16) -> DurableShardDir {
        DurableShardDir(self.durable_class(class).join(shard.to_string()))
    }

    pub fn disk_lease_owners(&self) -> PathBuf {
        self.disk_leases().join("owners")
    }

    pub fn management_attempt(&self, id: AttemptId) -> PathBuf {
        self.management().join(id.to_string())
    }

    pub fn management_job(&self, id: AttemptId) -> PathBuf {
        self.management_attempt(id).join("job.json")
    }

    pub fn fault(&self, name: &str) -> PathBuf {
        self.faults().join(name)
    }

    pub fn cluster(&self) -> ClusterDir {
        ClusterDir(self.0.join("cluster"))
    }

    pub fn peer(&self) -> PeerDir {
        PeerDir(self.0.join("peer"))
    }
}

// Command-line parsers build a state root from an argument as they would a path.
impl From<OsString> for StateRoot {
    fn from(path: OsString) -> Self {
        Self::new(path)
    }
}

impl AttemptDir {
    // Records durably that a supervisor was asked to start, before it is, so
    // recovery knows the start may have happened; the supervisor must claim the
    // work before it creates anything.
    pub fn write_launch_intent(&self) -> io::Result<()> {
        let mut file = match File::options()
            .write(true)
            .create_new(true)
            .open(self.launch_intent())
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
            Err(error) => return Err(error),
        };
        file.write_all(b"a supervisor was requested\n")?;
        file.sync_all()?;
        File::open(&self.0)?.sync_all()
    }

    pub fn log(&self, stream: LogStream) -> PathBuf {
        self.0.join(stream.file_name())
    }
}

impl InstanceDir {
    pub fn private_staging(&self, id: DiskStagingId) -> PathBuf {
        self.0.join(format!("private-{id}.ext4.tmp"))
    }
}

impl DurableShardDir {
    // An object's files are named by the hex SHA-256 of its key, so any key
    // is a safe file name.
    pub fn object(&self, name: &str) -> PathBuf {
        self.objects().join(format!("{name}.db"))
    }

    // The sequence of the last commit applied to the object's file.
    pub fn object_record(&self, name: &str) -> PathBuf {
        self.objects().join(format!("{name}.json"))
    }

    // A commit kept whole before its pages are written, so a crash in the
    // middle of writing them can finish them.
    pub fn object_pending(&self, name: &str) -> PathBuf {
        self.objects().join(format!("{name}.commit"))
    }
}
