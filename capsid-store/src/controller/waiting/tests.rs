use capsid_core::testing::Result;
use capsid_database::StoreError;
use capsid_model::{
    InstanceSpec, NamedCreation, RunSpec, Valid, api::Creation, placement::Priority,
    run::RunSource, time::UnixMillis, workload::Spec,
};
use capsid_placement::Candidate;

use crate::{
    NewInstance,
    controller::waiting::*,
    testing::{self, candidate},
};

struct Cluster {
    store: ControllerStore,

    workers: [Candidate; 1],
}

// A run or a job that tries to start whenever the test says so.
#[derive(Clone)]
struct Work {
    request: RequestId,

    run: NamedCreation,

    spec: InstanceSpec,
}

fn work(request: RequestId, name: &str, vcpus: u8) -> Result<Work> {
    let mut spec = testing::small_spec(name);
    spec.resources.vcpus = vcpus;
    spec.lifetime_ms = Some(MINUTE_MS);
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name": name, "image": "test", "resources": spec.resources, "egress": spec.egress,
    }))?;
    Ok(Work {
        request,
        run: NamedCreation {
            run,
            manifest: format!("sha256:{}", "b".repeat(64)).parse()?,
        },
        spec,
    })
}

impl Cluster {
    fn create(vcpus: u64) -> Result<Self> {
        let mut cluster = Self {
            store: testing::store()?,
            workers: [candidate(NodeId::new())],
        };
        cluster.resize(vcpus);
        Ok(cluster)
    }

    fn resize(&mut self, vcpus: u64) {
        let capacity = &mut self.workers[0].report.capacity;
        capacity.vcpus = vcpus;
        capacity.memory_total_mib = 1 << 20;
        capacity.memory_available_mib = 1 << 20;
    }

    fn run(&mut self, name: &str, vcpus: u8) -> Result<Work> {
        let work = work(RequestId::new(), name, vcpus)?;
        let source = RunSource::Resolved {
            manifest: work.run.manifest.clone(),
            spec: Box::new(work.spec.clone()),
        };
        self.store.begin_run(
            work.request,
            work.run.run.clone(),
            source,
            UnixMillis::now(),
        )?;
        Ok(work)
    }

    fn job(&mut self, name: &str) -> Result<Work> {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name": name, "kind": "job", "image": "test", "egress": "none",
        }))?;
        let workload = self.store.deploy_workload(
            RequestId::new(),
            Valid::create(spec)?,
            UnixMillis::now(),
        )?;
        work(workload.replicas[0].run_request, name, 1)
    }

    // Whether the work started.
    fn attempt(&mut self, work: &Work) -> Result<Option<Creation>> {
        let new = NewInstance::new(work.request, work.spec.clone(), UnixMillis::now())
            .run(work.run.clone())
            .scheduled(&self.workers);
        match self.store.create_instance(new) {
            Ok(creation) => Ok(Some(creation)),
            Err(StoreError::Unplaced(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn starts(&mut self, work: &Work) -> Result<bool> {
        Ok(self.attempt(work)?.is_some())
    }

    fn order(&self) -> Result<Vec<String>> {
        let pending = self.store.pending(UnixMillis::now())?;
        Ok(pending.into_iter().map(|waiting| waiting.name).collect())
    }
}

#[test]
fn test_room_goes_to_what_someone_waits_for_before_jobs() -> Result {
    let mut cluster = Cluster::create(1)?;
    let filler = cluster.run("filler", 1)?;
    assert!(cluster.starts(&filler)?);
    let (job, run) = (cluster.job("job")?, cluster.run("run", 1)?);
    assert!(!cluster.starts(&job)? && !cluster.starts(&run)?);
    assert_eq!(cluster.order()?, ["run", "job"]);

    // The job asks first, but the room is the run's.
    cluster.resize(2);
    assert!(!cluster.starts(&job)?);
    let pending = cluster.store.pending(UnixMillis::now())?;
    assert_eq!(pending[1].blocked.workers[0].rejection, Rejection::Held);
    assert!(cluster.starts(&run)?);
    assert!(!cluster.starts(&job)?);
    cluster.resize(3);
    assert!(cluster.starts(&job)?);
    assert_eq!(cluster.order()?, Vec::<String>::new());
    Ok(())
}

#[test]
fn test_a_job_that_waited_long_goes_before_new_runs() -> Result {
    let mut cluster = Cluster::create(1)?;
    let filler = cluster.run("filler", 1)?;
    assert!(cluster.starts(&filler)?);
    let (job, run) = (cluster.job("job")?, cluster.run("run", 1)?);
    assert!(!cluster.starts(&job)? && !cluster.starts(&run)?);
    cluster.store.waiting.age(job.request, PATIENCE_MS);
    assert_eq!(cluster.order()?, ["job", "run"]);
    Ok(())
}

#[test]
fn test_priority_then_the_smaller_project_then_age_decide() -> Result {
    let mut cluster = Cluster::create(1)?;
    let filler = cluster.run("filler", 1)?;
    assert!(cluster.starts(&filler)?);
    let (first, second) = (cluster.run("first", 1)?, cluster.run("second", 1)?);
    let team = serde_json::from_value(serde_json::json!({
        "request_id": RequestId::new(), "path": "team",
    }))?;
    let team = cluster.store.create_project(&team, UnixMillis::now())?.id;
    cluster.store.set_scope(Scope::Project(team));
    let smaller = cluster.run("smaller", 1)?;
    cluster.store.set_scope(Scope::All);
    let mut urgent = work(RequestId::new(), "urgent", 1)?;
    urgent.spec.priority = Priority::try_from(90)?;
    urgent.run.run.launch.priority = urgent.spec.priority;
    cluster.store.begin_run(
        urgent.request,
        urgent.run.run.clone(),
        RunSource::Resolved {
            manifest: urgent.run.manifest.clone(),
            spec: Box::new(urgent.spec.clone()),
        },
        UnixMillis::now(),
    )?;
    for work in [&first, &second, &smaller, &urgent] {
        assert!(!cluster.starts(work)?);
    }

    cluster.store.waiting.age(first.request, SECOND_MS);
    assert_eq!(cluster.order()?, ["urgent", "smaller", "first", "second"]);

    // A project sees only its own, at their places among all of them.
    cluster.store.set_scope(Scope::Project(team));
    let pending = cluster.store.pending(UnixMillis::now())?;
    assert_eq!(pending.len(), 1);
    assert_eq!((pending[0].position, &*pending[0].name), (2, "smaller"));
    Ok(())
}

#[test]
fn test_small_work_passes_a_large_one_until_that_waited_long() -> Result {
    let mut cluster = Cluster::create(3)?;
    let filler = cluster.run("filler", 1)?;
    assert!(cluster.starts(&filler)?);
    let large = cluster.run("large", 3)?;
    assert!(!cluster.starts(&large)?);
    let small = cluster.run("small", 1)?;
    assert!(cluster.starts(&small)?);

    cluster.store.waiting.age(large.request, LONG_WAIT_MS);
    assert!(!cluster.starts(&large)?);
    let late = cluster.run("late", 1)?;
    assert!(!cluster.starts(&late)?);
    let pending = cluster.store.pending(UnixMillis::now())?;
    assert_eq!(pending[1].name, "late");
    assert_eq!(pending[1].blocked.workers[0].rejection, Rejection::Held);
    Ok(())
}

#[test]
fn test_no_worker_is_kept_free_when_what_runs_there_never_ends() -> Result {
    let mut cluster = Cluster::create(3)?;
    let mut filler = cluster.run("filler", 1)?;
    filler.spec.lifetime_ms = None;
    assert!(cluster.starts(&filler)?);
    let large = cluster.run("large", 3)?;
    assert!(!cluster.starts(&large)?);
    cluster.store.waiting.age(large.request, LONG_WAIT_MS);
    assert!(!cluster.starts(&large)?);
    let small = cluster.run("small", 1)?;
    assert!(cluster.starts(&small)?);
    Ok(())
}

#[test]
fn test_a_long_queue_that_moves_does_not_outrank_a_new_project() -> Result {
    let mut cluster = Cluster::create(1)?;
    let filler = cluster.run("filler", 1)?;
    assert!(cluster.starts(&filler)?);
    let jobs = ["first", "second", "third"]
        .into_iter()
        .map(|name| cluster.job(name))
        .collect::<Result<Vec<_>>>()?;
    for job in &jobs {
        assert!(!cluster.starts(job)?);
        cluster.store.waiting.age(job.request, PATIENCE_MS);
    }
    let mut low = cluster.job("low")?;
    low.spec.priority = Priority::try_from(10)?;
    low.run.run.launch.priority = low.spec.priority;
    assert!(!cluster.starts(&low)?);
    cluster.store.waiting.age(low.request, PATIENCE_MS);

    // The jobs waited long, and then one of them got a place.
    cluster.resize(2);
    assert!(cluster.starts(&jobs[0])?);
    let team = serde_json::from_value(serde_json::json!({
        "request_id": RequestId::new(), "path": "team",
    }))?;
    let team = cluster.store.create_project(&team, UnixMillis::now())?.id;
    cluster.store.set_scope(Scope::Project(team));
    let newcomer = cluster.job("newcomer")?;
    cluster.store.set_scope(Scope::All);
    for work in [&jobs[1], &jobs[2], &low, &newcomer] {
        assert!(!cluster.starts(work)?);
    }
    // What was really passed over still goes first.
    assert_eq!(cluster.order()?, ["low", "newcomer", "second", "third"]);
    Ok(())
}

#[test]
fn test_splitting_into_projects_gains_no_share() -> Result {
    let mut cluster = Cluster::create(4)?;
    let mut projects = Vec::new();
    for path in ["split", "split/a", "split/b", "whole"] {
        let request = serde_json::from_value(serde_json::json!({
            "request_id": RequestId::new(), "path": path,
        }))?;
        projects.push(
            cluster
                .store
                .create_project(&request, UnixMillis::now())?
                .id,
        );
    }
    let [_, a, b, whole] = projects[..] else {
        return Err("missing projects".into());
    };
    cluster.store.set_scope(Scope::Project(a));
    let large = cluster.run("large", 3)?;
    assert!(cluster.starts(&large)?);
    cluster.store.set_scope(Scope::Project(whole));
    let small = cluster.run("small", 1)?;
    assert!(cluster.starts(&small)?);

    // `split/b` has nothing itself, but what is above it has the most.
    cluster.store.set_scope(Scope::Project(b));
    let from_split = cluster.run("from-split", 1)?;
    assert!(!cluster.starts(&from_split)?);
    cluster.store.set_scope(Scope::Project(whole));
    let from_whole = cluster.run("from-whole", 1)?;
    assert!(!cluster.starts(&from_whole)?);
    cluster.store.set_scope(Scope::All);
    assert_eq!(cluster.order()?, ["from-whole", "from-split"]);
    Ok(())
}
