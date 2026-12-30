mod saves;
mod simulation;
mod standby;

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    time::Instant,
};

use capsid_attempt::lease::Leases;
use capsid_cluster_protocol::sessions::LIVE_MS;
use capsid_cluster_registry::testing::{online_worker, silent_worker};
use capsid_controller::{Context, Core, testing};
use capsid_core::testing::Result;
use capsid_host::{BootTime, StateRoot, boot_time};
use capsid_model::{
    Instance, InstanceId, InstanceSpec, NodeId, RequestId, SleepReason, Valid, VolumeMount,
    failure::GRACE_MS,
    image::RuntimeImage,
    load::PreparedImage,
    placement::Class,
    relocation::{MoveRequest, State},
    standby::STANDBY_AFTER_MS,
    time::UnixMillis,
    volume::{self, Volume},
};
use capsid_placement::node::Report;
use capsid_store::{
    WorkerPresence, leased,
    testing::{
        candidate, new_instance, small_spec, valid_name,
        workers::{self, Workers},
    },
};

use crate::{poll, sweep, wake::wake};

// The steps that the slowest of these moves takes, with some to spare.
const ROUNDS: usize = 20;

// Memory for one sandbox of the fixtures, with its supervisor and the headroom
// of a worker, and not for two.
const ROOM_FOR_ONE_MIB: u64 = 900;

struct World {
    _directory: tempfile::TempDir,

    core: Core,

    workers: Workers,

    home: NodeId,

    away: NodeId,

    reports: BTreeMap<NodeId, Report>,

    unreachable: BTreeSet<NodeId>,

    // Those that can be reached again and report only once the leader has looked
    // at who did.
    late: BTreeSet<NodeId>,

    // What each worker heard last of the attempts that may run on there, and
    // when.
    leases: BTreeMap<NodeId, Leases>,

    heard: BTreeMap<NodeId, u64>,

    // How far the clock is ahead, and by how much more that of the leader, which
    // runs on a host that started at another time.
    passed_ms: u64,

    leader_ahead_ms: u64,

    epoch: u64,
}

impl World {
    fn create() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let core = testing::core(&StateRoot::new(directory.path()))?;
        let mut world = Self {
            _directory: directory,
            core,
            workers: Workers::default(),
            home: NodeId::new(),
            away: NodeId::new(),
            reports: BTreeMap::new(),
            unreachable: BTreeSet::new(),
            late: BTreeSet::new(),
            leases: BTreeMap::new(),
            heard: BTreeMap::new(),
            passed_ms: 0,
            leader_ahead_ms: 0,
            epoch: 1,
        };
        world.online(report(world.home))?;
        world.online(report(world.away))?;
        Ok(world)
    }

    fn context(&mut self) -> Result<Context<'_>> {
        let passed = self.passed_ms;
        let mut context = self.core.context()?;
        context.wall = context.wall.after(passed);
        Ok(context)
    }

    fn online(&mut self, report: Report) -> Result {
        let node = report.id;
        self.reports.insert(node, report);
        self.unreachable.remove(&node);
        self.heartbeat()?;
        self.observe(node, true, self.now()?.ms)
    }

    fn now(&self) -> Result<BootTime> {
        Ok(boot_time()?.after(self.passed_ms))
    }

    // The workers that can be reached report as they did last, and hear which
    // attempts may run on.
    fn heartbeat(&mut self) -> Result {
        let (root, store, now) = (&self.core.root, &self.core.store, self.now()?);
        for (&node, report) in &self.reports {
            if !self.unreachable.contains(&node) {
                online_worker(root, store, report.clone())?;
                self.heard.insert(node, now.ms);
                let attempts = leased(&store.authority(), node)?;
                if !attempts.is_empty() {
                    self.leases.insert(node, Leases::new(&now, attempts));
                }
            }
        }
        Ok(())
    }

    // Lets time go by, after which the workers report and the leader looks at who
    // did.
    fn pass(&mut self, ms: u64) -> Result {
        self.passed_ms += ms;
        let late = mem::take(&mut self.late);
        self.unreachable.extend(&late);
        self.heartbeat()?;
        self.look()?;
        self.unreachable.retain(|node| !late.contains(node));
        self.heartbeat()
    }

    fn look(&mut self) -> Result {
        let now = self.now()?.ms;
        for (node, heard) in self.heard.clone() {
            let silent = now - heard;
            if self.unreachable.contains(&node) {
                let report = self.reports[&node].clone();
                silent_worker(&self.core.root, &self.core.store, report, silent)?;
            }
            self.observe(node, silent < LIVE_MS, now)?;
        }
        Ok(())
    }

    // Nobody hears from `node` for long enough that it counts as unavailable.
    fn lose_contact(&mut self, node: NodeId) -> Result {
        self.silence(node, 2 * LIVE_MS)?;
        let now = self.now()?.ms;
        self.observe(node, false, now - GRACE_MS)?;
        self.observe(node, false, now)
    }

    fn silence(&mut self, node: NodeId, silent_ms: u64) -> Result {
        silent_worker(&self.core.root, &self.core.store, report(node), silent_ms)?;
        self.unreachable.insert(node);
        Ok(())
    }

    fn observe(&mut self, node: NodeId, online: bool, boot_ms: u64) -> Result {
        let presence = WorkerPresence {
            node,
            online,
            reported: true,
            leaving_ms: None,
        };
        self.core.store.observe_worker_availability(
            self.epoch,
            boot_ms + self.leader_ahead_ms,
            &[presence],
        )?;
        Ok(())
    }

    fn run(&mut self, spec: InstanceSpec) -> Result<Instance> {
        let new = new_instance(RequestId::new(), spec).on(self.home);
        let instance = self.core.store.create_instance(new)?.instance;
        self.workers.run(&mut self.core.store, self.home)?;
        self.find(instance.id)
    }

    fn with_volume(&mut self, spec: InstanceSpec) -> Result<(Instance, Volume)> {
        let volume = self.core.store.create_volume(
            RequestId::new(),
            Valid::create(volume::Spec {
                runtime: Default::default(),
                filesystem: volume::Filesystem::Ext4,
                name: valid_name("data"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            })?,
            self.home,
            UnixMillis::now(),
        )?;
        Workers::run_volumes(&mut self.core.store, self.home)?;
        let instance = self.run(InstanceSpec {
            mounts: vec![VolumeMount {
                volume: volume.id,
                target: "/data".into(),
                read_only: false,
            }],
            ..spec
        })?;
        Ok((instance, volume))
    }

    // Puts a sandbox to sleep, long enough ago for a standby.
    fn fall_asleep(&mut self, id: InstanceId) -> Result<Instance> {
        let asleep = self.core.store.sleep_instance(
            id,
            RequestId::new(),
            SleepReason::Requested,
            UnixMillis::now().before(STANDBY_AFTER_MS),
        )?;
        self.workers.run(&mut self.core.store, asleep.worker)?;
        let instance = self.find(id)?;
        assert!(instance.asleep());
        Ok(instance)
    }

    fn fill(&mut self, node: NodeId, name: &str) -> Result<InstanceId> {
        let mut full = report(node);
        full.capacity.memory_total_mib = ROOM_FOR_ONE_MIB;
        full.capacity.memory_sizes_mib = ROOM_FOR_ONE_MIB;
        full.capacity.memory_available_mib = ROOM_FOR_ONE_MIB;
        self.online(full)?;
        let new = new_instance(RequestId::new(), small_spec(name)).on(node);
        let instance = self.core.store.create_instance(new)?.instance;
        self.workers.run(&mut self.core.store, node)?;
        Ok(instance.id)
    }

    fn find(&self, id: InstanceId) -> Result<Instance> {
        Ok(self.core.store.find_instance(id)?)
    }

    fn wake(&mut self, id: InstanceId) -> Result<Instance> {
        self.heartbeat()?;
        wake(&mut self.context()?, id, Class::Urgent)?;
        self.find(id)
    }

    fn request(&mut self, id: InstanceId) -> Result {
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: None,
            force: false,
        };
        self.core
            .store
            .move_instance(id, &request, UnixMillis::now())?;
        Ok(())
    }

    // Lets the controller and the workers it reaches go on until nothing moves.
    fn settle(&mut self) -> Result {
        self.heartbeat()?;
        let nodes: Vec<_> = self.reports.keys().copied().collect();
        for _ in 0..ROUNDS {
            self.sweep()?;
            poll(&mut self.context()?)?;
            for &node in &nodes {
                self.work(node)?;
            }
            let now = UnixMillis::now().after(self.passed_ms);
            self.core.store.advance_sleep(now, Instant::now())?;
        }
        Ok(())
    }

    fn sweep(&mut self) -> Result {
        sweep(&mut self.context()?)?;
        Ok(())
    }

    // Lets `node` do all that it is asked for, if it can be reached.
    fn work(&mut self, node: NodeId) -> Result {
        if !self.unreachable.contains(&node) {
            let store = &mut self.core.store;
            let ready = store
                .awaited_images(node)?
                .into_iter()
                .map(|image| PreparedImage {
                    image,
                    failure: None,
                })
                .collect();
            let commits = store.commits();
            commits.loads().record_images(node, ready, Instant::now());
            self.workers.run(store, node)?;
            Workers::run_volumes(store, node)?;
            Workers::run_copies(store, node)?;
        }
        Ok(())
    }

    fn states(&self) -> Result<Vec<State>> {
        let moves = self.core.store.list_relocations()?;
        Ok(moves.into_iter().map(|record| record.state).collect())
    }
}

fn report(node: NodeId) -> Report {
    Report {
        restore: vec![workers::compatibility()],
        ..candidate(node).report
    }
}

#[test]
fn test_a_sandbox_without_room_where_it_slept_wakes_on_another_worker() -> Result {
    let mut world = World::create()?;
    let sandbox = world.run(small_spec("box"))?;
    let asleep = world.fall_asleep(sandbox.id)?;
    world.fill(world.home, "occupant")?;
    for _ in 0..2 {
        assert_eq!(world.wake(sandbox.id)?.sleep_error, None);
    }
    assert_eq!(world.states()?, [State::Copying]);

    world.settle()?;
    let woken = world.find(sandbox.id)?;
    assert_eq!(woken.worker, world.away);
    assert!(woken.serves_traffic() && woken.sleep.is_none());
    let told = &world.workers.told[&(world.away, sandbox.id)];
    assert_eq!(
        told.restore.as_ref().map(|restore| restore.checkpoint),
        asleep.sleep.map(|sleep| sleep.checkpoint)
    );
    assert_eq!(world.states()?, [State::Moved]);
    Ok(())
}

#[test]
fn test_a_running_sandbox_moves_with_its_memory_and_volume() -> Result {
    let mut world = World::create()?;
    let (sandbox, _) = world.with_volume(small_spec("box"))?;
    world.request(sandbox.id)?;
    world.settle()?;
    assert_eq!(world.states()?, [State::Moved]);
    let moved = world.find(sandbox.id)?;
    assert_eq!(moved.worker, world.away);
    assert!(moved.serves_traffic() && moved.sleep.is_none());
    assert!(
        world.workers.told[&(world.away, sandbox.id)]
            .restore
            .is_some()
    );
    assert_eq!(world.core.store.list_departures(world.home)?, []);
    Ok(())
}

#[test]
fn test_a_sandbox_runs_until_the_worker_it_moves_to_has_its_image() -> Result {
    let mut world = World::create()?;
    let sandbox = world.run(small_spec("box"))?;
    world.request(sandbox.id)?;
    for _ in 0..3 {
        poll(&mut world.context()?)?;
    }
    let awaited = RuntimeImage::of(&sandbox.spec);
    assert_eq!(world.states()?, [State::Preparing { node: world.away }]);
    assert!(
        world
            .core
            .store
            .awaited_images(world.away)?
            .contains(&awaited)
    );

    let failed = PreparedImage {
        image: awaited,
        failure: Some("no room for its disk".to_owned()),
    };
    let commits = world.core.store.commits();
    let loads = commits.loads();
    loads.record_images(world.away, vec![failed], Instant::now());
    poll(&mut world.context()?)?;
    assert!(matches!(&world.states()?[..], [State::Failed { .. }]));
    let stayed = world.find(sandbox.id)?;
    assert_eq!(stayed.worker, world.home);
    assert!(stayed.serves_traffic() && stayed.sleep.is_none());
    Ok(())
}
