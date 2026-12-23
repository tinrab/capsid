use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Keyring, Value};
use capsid_model::{
    InstanceId, NodeId, ProjectId, Valid,
    logs::{Sink, SinkStatus},
    project::Policy,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, instances, metering::Owner, projects, secrets},
    scope::Scope,
};

const PUT_LOG_SINK: &str = "
    INSERT INTO log_sinks (project, record) VALUES (?1, ?2)
    ON CONFLICT(project) DO UPDATE SET record = excluded.record";

const DELETE_LOG_SINK: &str = "DELETE FROM log_sinks WHERE project = ?1";

const LOG_SINK_BY_PROJECT: &str = "SELECT record FROM log_sinks WHERE project = ?1";

// Where the logs of an instance go, and what they are labelled with.
pub struct LogSource {
    // The project that set up the sink.
    pub sink: ProjectId,

    pub project: String,

    // Such as `function/embed`.
    pub owner: String,

    pub instance: String,
}

// A sink with what its requests need.
pub struct OpenSink {
    pub url: String,

    pub headers: BTreeMap<String, Value>,

    // Of the sink's project, which says where Capsid may connect for it.
    pub policy: Policy,
}

// The sink of the nearest project from `project` upwards.
fn nearest(connection: &Connection, project: ProjectId) -> Result<Option<(ProjectId, Sink)>> {
    for level in projects::path_ids(connection, project)?.into_iter().rev() {
        if let Some(sink) = records::get(connection, LOG_SINK_BY_PROJECT, [level])? {
            return Ok(Some((level, sink)));
        }
    }
    Ok(None)
}

// The path of a project as the sink's owner writes it, without the projects
// above, whose names are not for them.
fn below(owner: &str, path: &str) -> String {
    let above = owner.rfind('/').map_or(0, |end| end + 1);
    path.get(above..).unwrap_or(path).to_owned()
}

impl ControllerStore {
    pub fn put_log_sink(&mut self, sink: Option<Valid<Sink>>) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        match sink {
            Some(sink) => {
                for secret in sink.headers.values() {
                    if secrets::get(&tx, project, secret.as_str())?.is_none() {
                        return Err(StoreError::conflict(format!(
                            "secret {secret} does not exist"
                        )));
                    }
                }

                records::execute(
                    &tx,
                    PUT_LOG_SINK,
                    params![project, records::encode(&*sink)?],
                )?;
            }
            None => {
                records::execute(&tx, DELETE_LOG_SINK, [project])?;
            }
        }

        tx.commit()
    }

    // Says whether a project above has a sink, but not which: that is its own.
    pub fn inspect_log_sink(&self) -> Result<SinkStatus> {
        let project = self.project();
        let tx = self.connection.snapshot()?;
        Ok(match nearest(&tx, project)? {
            Some((owner, sink)) if owner == project => SinkStatus {
                sink: Some(sink),
                inherited: false,
            },
            found => SinkStatus {
                sink: None,
                inherited: found.is_some(),
            },
        })
    }

    // For the instances of a worker, also those that ended.
    pub fn get_log_source(&self, node: NodeId, id: InstanceId) -> Result<Option<LogSource>> {
        let tx = self.connection.snapshot()?;
        let Some(instance) = instances::get(&tx, id)? else {
            return Ok(None);
        };
        if instance.worker != node {
            return Ok(None);
        }

        let Some((sink, _)) = nearest(&tx, instance.project)? else {
            return Ok(None);
        };
        Ok(Some(LogSource {
            sink,
            project: below(
                &projects::find(&tx, sink)?.path,
                &projects::find(&tx, instance.project)?.path,
            ),
            owner: Owner::of(&tx, &instance)?.name,
            instance: instance.spec.name.to_string(),
        }))
    }

    pub fn open_log_sink(&self, keyring: &Keyring, project: ProjectId) -> Result<Option<OpenSink>> {
        let tx = self.connection.snapshot()?;
        let Some(sink) = records::get::<Sink>(&tx, LOG_SINK_BY_PROJECT, [project])? else {
            return Ok(None);
        };
        let mut headers = BTreeMap::new();
        for (name, secret) in sink.headers {
            let reference = secrets::get(&tx, project, secret.as_str())?
                .ok_or_else(|| StoreError::conflict(format!("secret {secret} does not exist")))?
                .reference;
            let value = self.resolve_secret(keyring, Scope::Project(project), reference)?;
            headers.insert(name, value);
        }
        Ok(Some(OpenSink {
            url: sink.url,
            headers,
            policy: projects::terms(&tx, project)?.policy(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{RequestId, SecretName, project::CreateRequest, time::UnixMillis};

    use super::*;
    use crate::testing::{self, keyring, new_instance, small_spec};

    fn project(store: &mut ControllerStore, path: &str) -> Result<ProjectId> {
        let request = CreateRequest {
            request_id: RequestId::new(),
            path: path.into(),
            kind: None,
            profile: None,
            labels: Default::default(),
        };
        store.set_scope(Scope::All);
        Ok(store.create_project(&request, UnixMillis::from_ms(1))?.id)
    }

    fn sink(headers: &[(&str, &str)]) -> Result<Valid<Sink>> {
        let headers = headers
            .iter()
            .map(|(name, secret)| Ok(((*name).to_owned(), SecretName::create(*secret)?)))
            .collect::<Result<_>>()?;
        Ok(Valid::create(Sink {
            url: "https://otel.example/v1/logs".into(),
            headers,
        })?)
    }

    #[test]
    fn test_logs_go_to_the_nearest_sink_with_the_secrets_of_its_project() -> Result {
        let mut store = testing::store()?;
        let key = keyring(&mut store)?;
        let acme = project(&mut store, "acme")?;
        let shop = project(&mut store, "acme/shop")?;

        store.set_scope(Scope::Project(shop));
        let node = NodeId::new();
        let new = new_instance(RequestId::new(), small_spec("web")).on(node);
        let instance = store.create_instance(new)?.instance;
        assert!(store.get_log_source(node, instance.id)?.is_none());

        store.set_scope(Scope::Project(acme));
        let headers = [("x-api-key", "otel")];
        assert!(store.put_log_sink(Some(sink(&headers)?)).is_err());
        let put = |store: &mut ControllerStore| {
            let now = UnixMillis::now();
            store.put_secret(RequestId::new(), &key, "otel", None, b"word", now)
        };
        put(&mut store)?;
        store.put_log_sink(Some(sink(&headers)?))?;
        assert!(store.remove_secret("otel").is_err());

        let source = store
            .get_log_source(node, instance.id)?
            .ok_or("no log source")?;
        assert_eq!(
            (
                source.sink,
                source.project.as_str(),
                source.instance.as_str()
            ),
            (acme, "acme/shop", "web")
        );
        // Another worker learns nothing about it.
        assert!(store.get_log_source(NodeId::new(), instance.id)?.is_none());
        let open = store.open_log_sink(&key, acme)?.ok_or("no sink")?;
        assert_eq!(open.headers["x-api-key"].expose(), b"word");

        // The project below learns that there is one, and no more.
        store.set_scope(Scope::Project(shop));
        let status = store.inspect_log_sink()?;
        assert!(status.inherited && status.sink.is_none());
        store.put_log_sink(Some(sink(&[])?))?;
        let source = store.get_log_source(node, instance.id)?;
        assert_eq!(source.map(|source| source.sink), Some(shop));

        store.put_log_sink(None)?;
        store.set_scope(Scope::Project(acme));
        store.put_log_sink(None)?;
        store.remove_secret("otel")?;
        assert_eq!(store.inspect_log_sink()?, SinkStatus::default());
        Ok(())
    }
}
