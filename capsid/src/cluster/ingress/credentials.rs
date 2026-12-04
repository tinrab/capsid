use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs,
    num::NonZeroU16,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{Identity, Info, ScopedGrant, private_read};
use capsid_model::{
    AttemptId, Category, ClusterId, InstanceId, NodeId, PublishedPort, RevisionId, WorkloadId,
    publication::PublicationTarget, time::UnixMillis, versions,
};
use capsid_store::node::Ingress;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

pub(crate) const GRANT_TTL: Duration = Duration::from_secs(300);

// How far a grant certificate's validity may lead or trail another host's clock.
pub(crate) const CLOCK_SKEW: Duration = Duration::from_secs(30);

// A prepared route is reissued once less than this is left of its grant.
const REISSUE_BEFORE: Duration = Duration::from_secs(60);

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct IngressGrant {
    pub(crate) cluster: ClusterId,
    pub(crate) node: NodeId,
    pub(crate) workload: WorkloadId,
    pub(crate) revision: RevisionId,
    pub(crate) instance: InstanceId,
    pub(crate) attempt: AttemptId,
    pub(crate) port: NonZeroU16,
}

impl ScopedGrant for IngressGrant {
    const SCOPE: &'static str = "ingress";

    fn cluster(&self) -> ClusterId {
        self.cluster
    }

    fn fields(&self) -> Vec<&dyn Display> {
        vec![
            &self.node,
            &self.workload,
            &self.revision,
            &self.instance,
            &self.attempt,
            &self.port,
        ]
    }

    fn from_fields(cluster: ClusterId, fields: &[&str]) -> capsid_identity::Result<Self> {
        let [node, workload, revision, instance, attempt, port] = fields else {
            return Err(capsid_identity::Error::Invalid(
                "certificate does not authorize service ingress",
            ));
        };
        Ok(Self {
            cluster,
            node: capsid_identity::field(node)?,
            workload: capsid_identity::field(workload)?,
            revision: capsid_identity::field(revision)?,
            instance: capsid_identity::field(instance)?,
            attempt: capsid_identity::field(attempt)?,
            port: capsid_identity::field(port)?,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Configuration {
    pub(crate) cluster: Info,
    pub(crate) node: NodeId,
    pub(crate) ingress: Ingress,
    pub(crate) workload: WorkloadId,
    pub(crate) target: PublicationTarget,
    pub(crate) expires: UnixMillis,
    pub(crate) ports: BTreeMap<NonZeroU16, capsid_identity::Issued>,
}

impl Configuration {
    pub(crate) fn install(&self, root: &Path) -> Result<()> {
        self.validate()?;
        let file = path(root, self.workload, self.target.attempt);
        capsid_host::private_directory(
            file.parent()
                .ok_or_else(|| Error::internal("ingress route has no parent"))?,
        )?;
        let bytes = serde_json::to_vec(self)?;
        if fs::read(&file).ok().as_deref() != Some(bytes.as_slice()) {
            capsid_host::atomic_json(&file, self)?;
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.ingress.validate()?;
        if self.ingress.version() != versions::CLUSTER_PROTOCOL || !self.ingress.available() {
            return Err(Error::invalid("unsupported or unavailable ingress route"));
        }

        if self.ports.is_empty() {
            return Err(Error::invalid("ingress route has no declared ports"));
        }

        for (port, credential) in &self.ports {
            let der = capsid_identity::certificates(&credential.certificate)?;
            let leaf = der
                .first()
                .ok_or_else(|| Error::internal("ingress route has no certificate"))?;
            let (grant, expires) = IngressGrant::read(leaf.as_ref())?;
            if grant
                != (IngressGrant {
                    cluster: self.cluster.id,
                    node: self.node,
                    workload: self.workload,
                    revision: self.target.revision,
                    instance: self.target.instance,
                    attempt: self.target.attempt,
                    port: *port,
                })
                || expires != self.expires
            {
                return Err(Error::internal(
                    "ingress certificate does not match its route identity or port",
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn export(
    root: &Path,
    workload: WorkloadId,
    target: &PublicationTarget,
    ports: &[PublishedPort],
) -> Result<Configuration> {
    let mut config: Configuration = private_read(&path(root, workload, target.attempt))?;
    config.validate()?;
    if config.workload != workload
        || config.target != *target
        || config.expires <= UnixMillis::now()
    {
        return Err(Error::internal(
            "proxy ingress route is stale or belongs to another target",
        ));
    }

    config
        .ports
        .retain(|port, _| ports.iter().any(|p| p.guest_port == *port));
    if ports
        .iter()
        .any(|port| !config.ports.contains_key(&port.guest_port))
    {
        return Err(Error::internal(
            "proxy binding is outside the declared ingress ports",
        ));
    }
    Ok(config)
}

pub(crate) fn path(root: &Path, workload: WorkloadId, attempt: AttemptId) -> PathBuf {
    root.publisher(workload)
        .ingress()
        .join(format!("{attempt}.json"))
}

pub(crate) fn retain(
    root: &Path,
    workload: WorkloadId,
    targets: &[PublicationTarget],
) -> Result<()> {
    let directory = root.publisher(workload).ingress();
    let Some(entries) = fs::read_dir(&directory).ignore_not_found()? else {
        return Ok(());
    };
    for entry in entries {
        let entry = entry?;
        let file = entry.path();
        let abandoned = file
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix('.'))
            .and_then(|name| name.strip_suffix(".tmp"))
            .is_some_and(|name| uuid::Uuid::parse_str(name).is_ok());
        if abandoned && entry.file_type()?.is_file() {
            // This directory has one writer. A completed prepare has no live atomic-json temp.
            fs::remove_file(file)?;
            continue;
        }

        let attempt: AttemptId = file
            .file_stem()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse().ok())
            .ok_or_else(|| Error::internal("unrecognized ingress credential filename"))?;
        if file.extension().is_none_or(|extension| extension != "json")
            || !entry.file_type()?.is_file()
        {
            return Err(Error::internal("unrecognized ingress credential entry"));
        }
        if !targets.iter().any(|target| target.attempt == attempt) {
            fs::remove_file(file)?;
        }
    }
    Ok(capsid_host::sync_directory(directory)?)
}

pub(crate) fn prepare(
    root: &Path,
    workload: WorkloadId,
    target: &PublicationTarget,
    node: NodeId,
    ingress: Ingress,
    ports: &[PublishedPort],
) -> Result<()> {
    let identity = Identity::load(root)?;
    let current = UnixMillis::now();
    let path = path(root, workload, target.attempt);
    let wanted: BTreeSet<_> = ports.iter().map(|p| p.guest_port).collect();
    match private_read::<Configuration>(&path).map_err(Error::from) {
        Ok(old)
            if old.cluster.id == identity.info.id
                && old.node == node
                && old.ingress == ingress
                && old.workload == workload
                && old.target == *target
                && old.expires > current + REISSUE_BEFORE
                && old.ports.keys().copied().collect::<BTreeSet<_>>() == wanted =>
        {
            return Ok(());
        }
        Ok(_) => {}
        Err(error) if error.category() == Category::NotFound => {}
        Err(error) => return Err(error),
    }

    let expires = capsid_identity::whole_seconds(current + GRANT_TTL);
    let mut credentials = BTreeMap::new();
    for port in wanted {
        let grant = IngressGrant {
            cluster: identity.info.id,
            node,
            workload,
            revision: target.revision,
            instance: target.instance,
            attempt: target.attempt,
            port,
        };
        credentials.insert(
            port,
            capsid_identity::issue_grant(&identity, grant.uri(), current - CLOCK_SKEW, expires)?,
        );
    }

    capsid_host::private_directory(
        path.parent()
            .ok_or_else(|| Error::internal("ingress credential has no parent"))?,
    )?;
    Ok(capsid_host::atomic_json(
        &path,
        &Configuration {
            cluster: identity.info,
            node,
            ingress,
            workload,
            target: target.clone(),
            expires,
            ports: credentials,
        },
    )?)
}
