use std::path::PathBuf;

use capsid_host::{
    ServiceTask,
    net::{self, ErrorLog},
};
use capsid_model::{cluster::WorkerSession, versions};
use capsid_p2p::{Incoming, PeerId};
use capsid_store::node::Ingress;
use tokio::{
    sync::watch,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::cluster;
use capsid_attachment::direct;
use capsid_membership::{p2p::Network, peers};
use crate::cluster::ingress_server;
use capsid_error::{Error, Result};

static STREAM_ERRORS: ErrorLog = ErrorLog::new("worker peer stream");

pub(crate) struct PeerIngress {
    peer: PeerId,
    task: ServiceTask<Error>,
}

impl PeerIngress {
    pub(crate) fn start(
        root: PathBuf,
        mut network: Network,
        direct: Option<crate::cluster::attachments::direct_worker::Context>,
        private: Option<watch::Receiver<Option<WorkerSession>>>,
    ) -> Result<Self> {
        let handle = network
            .runtime
            .as_ref()
            .ok_or_else(|| Error::internal("worker peer runtime is missing"))?
            .handle();
        let status = handle.status();
        if direct.is_some() {
            network.require_data()?;
        }

        // Leave capacity for the authority checks and the worker's control reports.
        let data_streams = status
            .limits
            .management_streams
            .saturating_sub(status.limits.management_reserved);
        let streams = Streams {
            root,
            direct,
            private,
            data_streams,
            running: JoinSet::new(),
        };
        let task = ServiceTask::spawn("worker peer task", move |stop| async move {
            let result = streams.run(&mut network, stop).await;
            Network::finish(Some(network), result).await
        });
        Ok(Self {
            peer: status.peer,
            task,
        })
    }

    pub(crate) fn ingress(&self) -> Result<Ingress> {
        self.check()?;
        Ok(Ingress::Libp2p {
            version: versions::CLUSTER_PROTOCOL,
            peer: self.peer,
            connected: true,
        })
    }

    pub(crate) fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

struct Streams {
    root: PathBuf,
    direct: Option<crate::cluster::attachments::direct_worker::Context>,
    private: Option<watch::Receiver<Option<WorkerSession>>>,
    data_streams: usize,
    running: JoinSet<Result<()>>,
}

impl Streams {
    async fn run(mut self, network: &mut Network, stop: CancellationToken) -> Result<()> {
        let result = loop {
            tokio::select! {
                () = stop.cancelled() => break Ok(()),
                Some(result) = network.api.join_next() => {
                    break result
                        .map_err(Error::from)
                        .flatten()
                        .and(Err(Error::internal("worker peer API stopped")));
                }
                Some(result) = self.running.join_next(), if !self.running.is_empty() => {
                    report_stream(result);
                }
                incoming = network.incoming.recv() => match incoming {
                    Some(incoming) => self.serve(incoming),
                    None => break Err(Error::internal("worker peer runtime stopped")),
                },
            }
        };
        self.running.shutdown().await;
        result
    }

    fn serve(&mut self, incoming: Incoming) {
        while let Some(result) = self.running.try_join_next() {
            report_stream(result);
        }

        if !incoming.management
            || incoming.protocol != capsid_cluster_protocol::DATA_PROTOCOL
            || self.direct.is_none()
            || self.running.len() >= self.data_streams
        {
            return;
        }

        let (root, direct, private) =
            (self.root.clone(), self.direct.clone(), self.private.clone());
        self.running.spawn(async move {
            super::with_authority(&root, cluster::Role::Worker, incoming.peer, |origin| {
                let serving = |socket| {
                    ingress_server::serve(root.clone(), socket, direct, private, Some(origin))
                };
                net::serve_bridged(incoming.stream, serving)
            })
            .await
        });
    }
}

fn report_stream(result: std::result::Result<Result<()>, JoinError>) {
    if let Err(error) = result.map_err(Error::from).flatten() {
        STREAM_ERRORS.report(&error);
    }
}
