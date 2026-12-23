use std::{fs, mem, num::NonZeroU64, path::Path};

use capsid_authority::Authority;
use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Attempt, AttemptId, InstanceSpec, NodeId, ObservedState, OperationKind, RequestId,
    cluster::WorkerSession,
    execution::{Command, Delivery, HISTORY_CAPACITY},
    time::{BootId, UnixMillis},
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_store::{
    ControllerStore, NewInstance,
    testing::{accept_execution, enrolled_journal, image_id, spec, store},
};
use capsid_worker_journal::WorkerJournal;

use super::*;

fn source_store(path: &Path) -> capsid_database::Result<ControllerStore> {
    ControllerStore::open(&Authority::isolated(path)?)
}

struct Fixture {
    root: tempfile::TempDir,

    source: ControllerStore,

    journal: WorkerJournal,

    worker: Worker,

    session: WorkerSession,

    node: NodeId,

    id: InstanceId,

    first: Attempt,
}

impl Fixture {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let worker = testing::worker(&StateRoot::new(root.path().join("worker")))?;
        let (journal, session) = enrolled_journal(&root.path().join("worker/worker.db"))?;
        let node = session.node;
        let mut source = source_store(&root.path().join("source.db"))?;
        let spec = InstanceSpec {
            image: image_id('a'),
            argv: vec!["/bin/true".to_owned()],
            ..spec("retained")
        };
        let initial = source
            .create_instance(NewInstance::new(RequestId::new(), spec, UnixMillis::now()).on(node))?
            .instance;
        let first = Attempt {
            id: initial.attempt,
            instance: initial.id,
            observed: initial.observed,
        };
        let mut f = Self {
            root,
            source,
            journal,
            worker,
            session,
            node,
            id: initial.id,
            first,
        };
        f.pump()?;
        Ok(f)
    }

    fn delivery(&self, command: Command) -> Delivery {
        Delivery {
            session: self.session,
            command,
        }
    }

    fn pump(&mut self) -> Result {
        for _ in 0..32 {
            let command = self
                .source
                .worker_command(self.node, self.journal.get_execution_receipt()?.as_ref())?;
            let observed = self
                .journal
                .list_execution_observations()?
                .into_iter()
                .next();
            let idle = command.is_none() && observed.is_none();
            if let Some(observation) = observed {
                self.source
                    .worker_observation(self.node, &observation, UnixMillis::from_ms(1))?;
                self.journal.acknowledge_execution(
                    observation.instance.id,
                    observation.instance.attempt,
                    observation.sequence,
                )?;
            }
            if let Some(command) = command {
                let delivery = self.delivery(command);
                accept_execution(&mut self.journal, &delivery)?;
            }
            if idle {
                return Ok(());
            }
        }
        Err("command/observation loop did not converge".into())
    }

    fn finish(&mut self) -> Result {
        let current = self.journal.find_execution_instance(self.id)?;
        let directory = self
            .root
            .path()
            .join("worker/attempts")
            .join(current.attempt.to_string());
        fs::create_dir_all(&directory)?;
        fs::write(directory.join("sentinel"), "owned")?;
        let stopped = ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        };
        self.journal
            .observe_execution(self.id, current.attempt, stopped.clone())?;
        self.journal.put_attempt(
            &WorkerRecord {
                instance: self.id,
                attempt: current.attempt,
                host_boot_id: capsid_host::boot_id()?,
                supervisor: None,
                observed: stopped,
                cleanup: CleanupState::TerminationConfirmed,
            },
            UnixMillis::now(),
        )?;
        self.journal.complete_execution(
            self.id,
            current.attempt,
            &Default::default(),
            &Default::default(),
        )?;
        self.pump()
    }

    fn fill(&mut self) -> Result {
        self.finish()?;
        for _ in 0..HISTORY_CAPACITY {
            self.source.request_operation(
                self.id,
                RequestId::new(),
                OperationKind::Start,
                UnixMillis::now(),
            )?;
            self.pump()?;
            self.finish()?;
        }
        Ok(())
    }

    fn count(&self) -> Result<u64> {
        Ok(self.source.history_count(self.id)?)
    }
}

#[test]
fn test_cleanup_receipt_replay_survives_projection_loss_and_retired_ids_cannot_return() -> Result {
    let mut f = Fixture::create()?;
    f.fill()?;
    assert_eq!(f.count()?, 16);
    let requested = f.journal.list_execution_collections(None)?;
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0].id, f.first.id);
    f.worker.collect_history()?;
    assert_eq!(
        f.count()?,
        16,
        "filesystem cleanup alone cannot change controller history"
    );
    assert!(
        !f.root
            .path()
            .join("worker/attempts")
            .join(f.first.id.to_string())
            .exists()
    );
    let proof = f.journal.list_execution_observations()?.remove(0);
    f.source
        .worker_observation(f.node, &proof, UnixMillis::from_ms(1))?;
    assert_eq!(f.count()?, 15);
    let old = mem::replace(&mut f.source, store()?);
    drop(old);
    fs::remove_file(f.root.path().join("source.db"))?;
    f.source = source_store(&f.root.path().join("source.db"))?;
    f.source
        .worker_observation(f.node, &proof, UnixMillis::from_ms(1))?;
    assert_eq!(f.source.find_instance("retained")?.pruned_attempts, 1);
    f.journal
        .acknowledge_execution(f.id, proof.instance.attempt, proof.sequence)?;
    f.pump()?;
    assert!(f.journal.get_attempt(f.first.id)?.is_none());
    let mut command = Command {
        checkpoints: Vec::new(),
        restore: None,
        arm: None,
        management: Vec::new(),
        collect: Vec::new(),
        protocol: versions::CLUSTER_PROTOCOL,
        sequence: NonZeroU64::new(
            f.journal
                .get_execution_receipt()?
                .ok_or("no receipt")?
                .sequence
                .get()
                + 1,
        )
        .ok_or("zero")?,
        instance: f.journal.find_execution_instance(f.id)?,
        attempts: f.journal.list_execution_attempts(f.id)?,
    };
    command.attempts.push(f.first.clone());
    let delivery = f.delivery(command);
    assert!(accept_execution(&mut f.journal, &delivery).is_err());
    Ok(())
}

#[test]
fn test_collection_without_grant_or_for_current_or_predecessor_is_rejected() -> Result {
    let mut f = Fixture::create()?;
    f.fill()?;
    let current = f.journal.find_execution_instance(f.id)?;
    for candidate in [
        current.attempt,
        current.previous_attempt.ok_or("no predecessor")?,
        AttemptId::new(),
    ] {
        let command = Command {
            checkpoints: Vec::new(),
            restore: None,
            arm: None,
            management: Vec::new(),
            collect: vec![candidate],
            protocol: versions::CLUSTER_PROTOCOL,
            sequence: NonZeroU64::new(
                f.journal
                    .get_execution_receipt()?
                    .ok_or("no receipt")?
                    .sequence
                    .get()
                    + 1,
            )
            .ok_or("zero")?,
            instance: current.clone(),
            attempts: f.journal.list_execution_attempts(f.id)?,
        };
        let delivery = f.delivery(command);
        assert!(accept_execution(&mut f.journal, &delivery).is_err());
    }
    let mut record = f
        .journal
        .get_attempt(current.attempt)?
        .ok_or("no current")?;
    record.host_boot_id = BootId::new();
    f.journal.put_attempt(&record, UnixMillis::now())?;
    let base = f.journal.list_execution_observations()?.remove(0);
    for candidate in [
        current.attempt,
        current.previous_attempt.ok_or("no previous")?,
        f.source.list_attempts("retained")?[1].id,
    ] {
        let mut bad = base.clone();
        let mut proof = f.journal.get_attempt(candidate)?.ok_or("no owner")?;
        proof.cleanup = CleanupState::ResourcesRemoved;
        bad.collected = vec![proof];
        assert!(
            f.source
                .worker_observation(f.node, &bad, UnixMillis::from_ms(1))
                .is_err()
        );
        assert_eq!(f.count()?, 16);
    }
    let mut bad = base;
    let mut first = f.journal.get_attempt(f.first.id)?.ok_or("no oldest")?;
    first.cleanup = CleanupState::ResourcesRemoved;
    let mut pinned = f
        .journal
        .get_attempt(current.attempt)?
        .ok_or("no current")?;
    pinned.cleanup = CleanupState::ResourcesRemoved;
    bad.collected = vec![first, pinned];
    assert!(
        f.source
            .worker_observation(f.node, &bad, UnixMillis::from_ms(1))
            .is_err()
    );
    assert_eq!(
        f.count()?,
        16,
        "the whole receipt must validate before any pruning"
    );
    Ok(())
}

#[test]
fn test_filesystem_error_holds_the_grant_and_other_history_and_retry_budget_stay_intact() -> Result
{
    let mut f = Fixture::create()?;
    f.fill()?;
    let jail = f.root.path().join("worker/jails/firecracker");
    fs::create_dir_all(&jail)?;
    let obstruction = jail.join(f.first.id.to_string());
    fs::write(&obstruction, "deliberate non-directory")?;
    f.worker.collect_history()?;
    assert_eq!(f.count()?, 16);
    assert_eq!(f.journal.list_execution_collections(None)?.len(), 1);
    assert!(matches!(
        f.source
            .request_operation(f.id, RequestId::new(), OperationKind::Start, UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    fs::remove_file(obstruction)?;
    f.worker.collect_history()?;
    f.pump()?;
    assert_eq!(f.count()?, 15);
    Ok(())
}

#[test]
fn test_repeated_retained_starts_keep_runtime_history_and_files_bounded() -> Result {
    let mut f = Fixture::create()?;
    f.finish()?;
    for _ in 0..40 {
        f.source.request_operation(
            f.id,
            RequestId::new(),
            OperationKind::Start,
            UnixMillis::now(),
        )?;
        f.pump()?;
        f.finish()?;
        f.worker.collect_history()?;
        f.pump()?;
        assert!(f.count()? < HISTORY_CAPACITY);
        assert!(len_u64(f.journal.list_execution_attempts(f.id)?.len()) <= HISTORY_CAPACITY);
    }
    let files = fs::read_dir(f.root.path().join("worker/attempts"))?.count();
    assert!(files <= 16);
    let journal = rusqlite::Connection::open(f.root.path().join("worker/worker.db"))?;
    let heavy: i64 = journal.query_row("SELECT count(*) FROM attempts", [], |r| r.get(0))?;
    assert!(heavy <= 16);
    let retired: i64 =
        journal.query_row("SELECT count(*) FROM execution_retired_attempts", [], |r| {
            r.get(0)
        })?;
    assert_eq!(retired, 25);
    Ok(())
}

#[test]
fn test_collection_requires_journal_proof_and_process_death_and_keeps_the_current_files() -> Result
{
    let mut f = Fixture::create()?;
    f.fill()?;
    let directory = f.worker.root.attempt(f.first.id);
    let mut record = f.journal.get_attempt(f.first.id)?.ok_or("no oldest")?;
    record.cleanup = CleanupState::Pending;
    f.journal.put_attempt(&record, UnixMillis::now())?;
    f.worker.collect_history()?;
    assert!(directory.join("sentinel").exists());

    record.cleanup = CleanupState::TerminationConfirmed;
    f.journal.put_attempt(&record, UnixMillis::now())?;
    let mut snapshot = Snapshot {
        schema_version: versions::STATE_RECORD,
        attempt: f.first.id,
        supervisor: ProcessOnBoot::current()?,
        runtime: ProcessState::NotStarted,
        disk_claims: capsid_attempt::DiskClaimState::Unclaimed,
        observed: ObservedState::Stopped { outcome: None },
    };
    capsid_host::atomic_json(&directory.status(), &snapshot)?;
    f.worker.collect_history()?;
    assert!(directory.join("sentinel").exists());

    let mut child = TestProcess(process::Command::new("sleep").arg("30").spawn()?);
    snapshot.supervisor.process.start_ticks = 0;
    snapshot.runtime = ProcessState::Running {
        process: capsid_host::process_identity(child.0.id())?,
    };
    capsid_host::atomic_json(&directory.status(), &snapshot)?;
    f.worker.collect_history()?;
    assert!(directory.join("sentinel").exists());

    child.0.kill()?;
    child.0.wait()?;
    f.worker.collect_history()?;
    f.pump()?;
    assert!(!directory.exists());
    assert!(f.journal.get_attempt(f.first.id)?.is_none());
    assert_eq!(f.source.find_instance("retained")?.pruned_attempts, 1);
    let current = f.journal.find_execution_instance(f.id)?.attempt;
    assert!(f.worker.root.attempt(current).join("sentinel").exists());
    Ok(())
}

#[test]
fn test_removal_covers_the_files_of_every_attempt() -> Result {
    let mut f = Fixture::create()?;
    f.finish()?;
    f.source.request_operation(
        f.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    f.pump()?;
    f.finish()?;
    let last = f.journal.find_execution_instance(f.id)?.attempt;
    f.source.request_operation(
        f.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    f.pump()?;
    f.worker.reconcile()?;
    assert_eq!(observed(&f.worker, f.id)?, ObservedState::Removed);
    for attempt in [f.first.id, last] {
        assert!(!f.worker.root.attempt(attempt).exists());
        assert_eq!(
            f.journal.get_attempt(attempt)?.map(|record| record.cleanup),
            Some(CleanupState::ResourcesRemoved)
        );
    }
    Ok(())
}
