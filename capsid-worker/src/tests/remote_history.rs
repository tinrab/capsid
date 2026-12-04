use std::{fs, mem, num::NonZeroU64};

use capsid_database::StoreError;
use capsid_model::{
    Attempt, AttemptId, InstanceSpec, NodeId, ObservedState, OperationKind, RequestId,
    cluster::WorkerSession,
    execution::{Command, Delivery},
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_store::{
    ControllerStore, NewInstance,
    testing::{Result, enrolled_journal, image_id, spec},
};
use capsid_worker_journal::{HISTORY_CAPACITY, WorkerJournal};

use super::*;
use crate::Worker;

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
        let worker = crate::testing::worker(&root.path().join("worker"))?;
        let (journal, session) = enrolled_journal(&root.path().join("worker/worker.db"))?;
        let node = session.node;
        let mut source = ControllerStore::open(&capsid_authority::Authority::isolated(
            &root.path().join("source.db"),
        )?)?;
        let spec = InstanceSpec {
            image: image_id('a'),
            argv: vec!["/bin/true".to_owned()],
            ..spec("retained")
        };
        let initial = source
            .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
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
                self.source.worker_observation(self.node, &observation)?;
                self.journal.acknowledge_execution(
                    observation.instance.id,
                    observation.instance.attempt,
                    observation.sequence,
                )?;
            }
            if let Some(command) = command {
                self.journal.accept_execution(&self.delivery(command))?;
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
        self.journal.put(&WorkerRecord {
            instance: self.id,
            attempt: current.attempt,
            host_boot_id: capsid_host::boot_id()?,
            supervisor: None,
            observed: stopped,
            cleanup: CleanupState::TerminationConfirmed,
        })?;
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
            self.source
                .request_operation(self.id, RequestId::new(), OperationKind::Start)?;
            self.pump()?;
            self.finish()?;
        }
        Ok(())
    }

    fn count(&self) -> Result<usize> {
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
    f.worker.collect_remote_history(&mut f.journal)?;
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
    f.source.worker_observation(f.node, &proof)?;
    assert_eq!(f.count()?, 15);
    let old = mem::replace(&mut f.source, capsid_store::testing::store()?);
    drop(old);
    fs::remove_file(f.root.path().join("source.db"))?;
    f.source = ControllerStore::open(&capsid_authority::Authority::isolated(
        &f.root.path().join("source.db"),
    )?)?;
    f.source.worker_observation(f.node, &proof)?;
    assert_eq!(f.source.find_instance("retained")?.pruned_attempts, 1);
    f.journal
        .acknowledge_execution(f.id, proof.instance.attempt, proof.sequence)?;
    f.pump()?;
    assert!(f.journal.get(f.first.id)?.is_none());
    let mut command = Command {
        checkpoints: Vec::new(),
        restore: None,
        templates: Vec::new(),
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
    assert!(f.journal.accept_execution(&f.delivery(command)).is_err());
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
            templates: Vec::new(),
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
        assert!(f.journal.accept_execution(&f.delivery(command)).is_err());
    }
    let mut record = f.journal.get(current.attempt)?.ok_or("no current")?;
    record.host_boot_id = "changed-test-observation".into();
    f.journal.put(&record)?;
    let base = f.journal.list_execution_observations()?.remove(0);
    for candidate in [
        current.attempt,
        current.previous_attempt.ok_or("no previous")?,
        f.source.list_attempts("retained")?[1].id,
    ] {
        let mut bad = base.clone();
        let mut proof = f.journal.get(candidate)?.ok_or("no owner")?;
        proof.cleanup = CleanupState::ResourcesRemoved;
        bad.collected = vec![proof];
        assert!(f.source.worker_observation(f.node, &bad).is_err());
        assert_eq!(f.count()?, 16);
    }
    let mut bad = base;
    let mut first = f.journal.get(f.first.id)?.ok_or("no oldest")?;
    first.cleanup = CleanupState::ResourcesRemoved;
    let mut pinned = f.journal.get(current.attempt)?.ok_or("no current")?;
    pinned.cleanup = CleanupState::ResourcesRemoved;
    bad.collected = vec![first, pinned];
    assert!(f.source.worker_observation(f.node, &bad).is_err());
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
    f.worker.collect_remote_history(&mut f.journal)?;
    assert_eq!(f.count()?, 16);
    assert_eq!(f.journal.list_execution_collections(None)?.len(), 1);
    assert!(matches!(
        f.source
            .request_operation(f.id, RequestId::new(), OperationKind::Start),
        Err(StoreError::Busy(_))
    ));
    fs::remove_file(obstruction)?;
    f.worker.collect_remote_history(&mut f.journal)?;
    f.pump()?;
    assert_eq!(f.count()?, 15);
    Ok(())
}

#[test]
fn test_repeated_retained_starts_keep_runtime_history_and_files_bounded() -> Result {
    let mut f = Fixture::create()?;
    f.finish()?;
    for _ in 0..40 {
        f.source
            .request_operation(f.id, RequestId::new(), OperationKind::Start)?;
        f.pump()?;
        f.finish()?;
        f.worker.collect_remote_history(&mut f.journal)?;
        f.pump()?;
        assert!(f.count()? < HISTORY_CAPACITY);
        assert!(f.journal.list_execution_attempts(f.id)?.len() <= HISTORY_CAPACITY);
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
