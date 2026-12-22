use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    Instance, InstanceId, ProjectId, RequestId, Valid,
    project::Project,
    script::{HOST_WORKLOAD, HostSettings, HostStatus},
    time::UnixMillis,
    workload::{Lifecycle, Workload},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, projects,
        workloads::{self, Owner, deploy},
    },
    named,
    scope::{Requester, Scope},
};

// Projects that have a live script or a live script durable class, and aren't
// being removed.
const LIST_PROJECTS_WITH_SCRIPTS: &str = "
    SELECT p.record FROM projects p
    WHERE json_extract(p.record, '$.removal') IS NULL AND (
        EXISTS (SELECT 1 FROM scripts s WHERE s.project = p.id AND s.state <> 'removed')
        OR EXISTS (
            SELECT 1 FROM durable_classes c
            WHERE c.project = p.id AND c.state <> 'removed'
                AND json_extract(c.record, '$.spec.script') IS NOT NULL))
    ORDER BY p.path";

const LIST_HOSTS: &str = "
    SELECT record FROM workload_records
    WHERE state = 'active' AND json_extract(record, '$.script_host') IS NOT NULL
    ORDER BY rowid";

const GET_PROJECT_HOST: &str = "
    SELECT record FROM workload_records
    WHERE project = ?1 AND state <> 'removed'
        AND json_extract(record, '$.script_host') IS NOT NULL";

// The instances of a project's script host, in every revision.
const LIST_HOST_INSTANCES: &str = "
    SELECT i.record FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workloads w ON w.id = l.workload
    WHERE w.project = ?1 AND json_extract(w.record, '$.script_host') IS NOT NULL
        AND i.state <> 'removed'
    ORDER BY i.id";

// The projects whose script hosts have an instance on a worker.
pub(crate) const LIST_NODE_HOST_PROJECTS: &str = "
    SELECT DISTINCT i.project FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workloads w ON w.id = l.workload
    WHERE json_extract(w.record, '$.script_host') IS NOT NULL
        AND i.state <> 'removed' AND json_extract(i.record, '$.worker') = ?1";

const MANAGED: &str = "the workload script-host runs the project's scripts and is Capsid's own; change it with capsid script host";

// Refuses a change that a user asks for to the workload that runs the
// project's scripts.
pub(crate) fn refuse_managed(workload: &Workload) -> Result<()> {
    if workload.script_host.is_some() {
        return Err(StoreError::denied(MANAGED));
    }
    Ok(())
}

// Refuses a workload of the user's that would take the script host's name.
pub(crate) fn refuse_name(name: &str) -> Result<()> {
    if name == HOST_WORKLOAD {
        return Err(StoreError::denied(MANAGED));
    }
    Ok(())
}

pub(crate) fn list_host_instances(
    connection: &Connection,
    project: ProjectId,
) -> Result<Vec<Instance>> {
    records::list(connection, LIST_HOST_INSTANCES, [project])
}

pub(crate) fn get_project_host(
    connection: &Connection,
    project: ProjectId,
) -> Result<Option<Workload>> {
    records::get(connection, GET_PROJECT_HOST, [project])
}

// What the reconciliation of one project's script host came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostChange {
    Deployed,

    Removed,
}

impl ControllerStore {
    pub fn script_host(&self) -> Result<HostStatus> {
        let project = self.project();
        let settings = projects::find(&self.connection, project)?.script_host;
        let workload = get_project_host(&self.connection, project)?
            .filter(|workload| workload.state == Lifecycle::Active);
        Ok(HostStatus {
            settings,
            desired_replicas: workload
                .as_ref()
                .map_or(0, |workload| workload.desired_replicas),
            workload: workload.map(|workload| workload.id),
            instances: list_host_instances(&self.connection, project)?,
        })
    }

    // Takes effect when the leader next reconciles the project's host.
    pub fn set_script_host(&mut self, settings: Valid<HostSettings>) -> Result<HostStatus> {
        let id = self.project();
        let tx = self.connection.write()?;
        let mut project = projects::find(&tx, id)?;
        project.script_host = settings.into_inner();
        projects::update_project(&tx, &project)?;
        tx.commit()?;
        self.script_host()
    }

    // The instances that run the project's scripts.
    pub fn script_host_instances(&self, project: ProjectId) -> Result<Vec<Instance>> {
        list_host_instances(&self.connection, project)
    }

    // Whether the instance is a replica of its project's script host, which is
    // what lets it read the project's scripts and their secrets.
    pub fn is_script_host(&self, instance: InstanceId) -> Result<bool> {
        Ok(workloads::get_owner(&self.connection, instance)?
            .is_some_and(|workload| workload.script_host.is_some()))
    }

    // Deploys a script host for each project that has scripts and whose host
    // runs other settings or none, and removes the hosts of projects that
    // have none. A project that fails is reported, and the others go on.
    pub fn reconcile_script_hosts(
        &mut self,
        now: UnixMillis,
    ) -> Result<Vec<(ProjectId, Result<HostChange>)>> {
        let wanted: Vec<Project> = records::list(&self.connection, LIST_PROJECTS_WITH_SCRIPTS, [])?;
        let running: Vec<Workload> = records::list(&self.connection, LIST_HOSTS, [])?;
        let mut changes = Vec::new();
        for project in &wanted {
            let current = running
                .iter()
                .find(|workload| workload.project == project.id);
            if current.and_then(|workload| workload.script_host.as_ref())
                != Some(&project.script_host)
            {
                let result = self.deploy_script_host(project, now);
                match result {
                    Ok(false) => {}
                    result => changes.push((project.id, result.map(|_| HostChange::Deployed))),
                }
            }
        }

        for workload in running
            .iter()
            .filter(|workload| !wanted.iter().any(|project| project.id == workload.project))
        {
            let result = self.remove_script_host(workload, now);
            changes.push((workload.project, result.map(|()| HostChange::Removed)));
        }
        Ok(changes)
    }

    // False while the project's last host is still being removed.
    fn deploy_script_host(&mut self, project: &Project, now: UnixMillis) -> Result<bool> {
        let spec = Valid::create(project.script_host.workload()?)?;
        let tx = self.connection.write()?;
        let name = Target::Name(HOST_WORKLOAD.to_owned());
        let existing: Option<Workload> = named::get_named(&tx, Scope::Project(project.id), &name)?;
        if let Some(existing) = existing {
            if existing.script_host.is_none() {
                return Err(StoreError::conflict(
                    "the project has a workload named script-host; remove or rename it so that its scripts get a host",
                ));
            }

            if existing.state != Lifecycle::Active {
                return Ok(false);
            }
        }

        let mut workload = deploy(
            &tx,
            &Requester::controller(),
            project.id,
            RequestId::new(),
            spec,
            Owner::ScriptHost,
            now,
        )?;
        workload.script_host = Some(project.script_host.clone());
        workloads::update_workload(&tx, &workload, now)?;
        tx.commit()?;
        Ok(true)
    }

    fn remove_script_host(&mut self, workload: &Workload, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = workloads::find(&tx, workload.id)?;
        workloads::begin_removal(&tx, &mut workload, false, now)?;
        tx.commit()
    }
}
