use std::{
    num::NonZeroU16,
    path::{Path, PathBuf},
    sync::Arc,
};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_identity::private_read;
use capsid_membership::p2p;
use capsid_model::{NodeId, WorkloadId, publication::PublicationTarget, time::UnixMillis};
use capsid_protocol::forwarding;
use capsid_publication::routing::{Connecting, RemoteConnector, RemoteUpstream};

use crate::ingress::credentials::Configuration;

// Opens publisher routes to attempts on other workers.
pub struct Remotes;

impl RemoteConnector for Remotes {
    fn open(
        &self,
        root: &Path,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Arc<dyn RemoteUpstream>> {
        Ok(Arc::new(Remote::create(root, workload, target, node)?))
    }
}

// A route to a published port on another worker, carried over the cluster's
// data path with the per-port credential the controller issued for it.
#[derive(Clone)]
pub struct Remote {
    path: PathBuf,
    workload: WorkloadId,
    target: PublicationTarget,
    node: NodeId,
    root: PathBuf,
}

impl Remote {
    pub fn create(
        root: &Path,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Self> {
        let remote = Self {
            path: root.publisher(workload).ingress_route(target.attempt),
            workload,
            target: target.clone(),
            node,
            root: root.to_owned(),
        };
        remote.configuration()?;
        Ok(remote)
    }

    fn configuration(&self) -> Result<Configuration> {
        let config: Configuration = private_read(&self.path)?;
        config.validate()?;
        if config.workload != self.workload
            || config.target != self.target
            || config.node != self.node
            || config.expires <= UnixMillis::now()
        {
            return Err(Error::denied(
                "remote route capability expired or changed identity",
            ));
        }
        Ok(config)
    }

    async fn attach(&self, port: NonZeroU16) -> Result<Attachment> {
        let config = self.configuration()?;
        let credential = config
            .ports
            .get(&port)
            .ok_or_else(|| Error::denied("port not authorized by remote route"))?;
        capsid_host::with_deadline(
            forwarding::CONNECT_TIMEOUT,
            "worker ingress connection",
            async {
                let transport = p2p::connect_data(&self.root, config.ingress).await?;
                let stream = capsid_cluster_protocol::connect_worker(
                    &config.cluster,
                    credential.credentials(),
                    config.node,
                    capsid_cluster_protocol::INGRESS_ALPN,
                    transport,
                )
                .await?;
                Ok::<Attachment, Error>(Box::new(stream))
            },
        )
        .await?
    }
}

impl RemoteUpstream for Remote {
    fn connect(&self, port: NonZeroU16) -> Connecting<'_> {
        Box::pin(self.attach(port))
    }
}
