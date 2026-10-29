//! Worker ownership of peer streams and current Cell authorization leases.

use crate::versions;
use std::{io, path::PathBuf};

use cell_p2p::PeerId;
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

use super::Network;
use crate::cluster::{self, peers, sessions::Session};

pub(in crate::cluster) struct Task {
    peer: PeerId,
    stop: CancellationToken,
    task: JoinHandle<io::Result<()>>,
}

impl Task {
    pub fn start(
        root: PathBuf,
        mut network: Network,
        direct: Option<cluster::attachments::direct::worker::Context>,
        private: Option<watch::Receiver<Option<Session>>>,
    ) -> io::Result<Self> {
        let handle = network
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("worker peer runtime is missing"))?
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
        let peer = status.peer;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let task = tokio::spawn(async move {
            let mut streams = JoinSet::new();
            let mut failures = 0usize;
            let result = loop {
                tokio::select! {
                    _ = cancelled.cancelled() => break Ok(()),
                    Some(result) = network.api.join_next() => {
                        break result.map_err(io::Error::other).and_then(|value|value).and_then(|()|Err(io::Error::other("worker peer API stopped")));
                    }
                    Some(result) = streams.join_next(), if !streams.is_empty() => {
                        report_stream(result, &mut failures);
                    }
                    incoming = network.incoming.recv() => {
                        let Some(incoming) = incoming else { break Err(io::Error::other("worker peer runtime stopped")); };
                        while let Some(result) = streams.try_join_next() {
                            report_stream(result, &mut failures);
                        }
                        if !incoming.management || incoming.protocol != peers::DATA_PROTOCOL || direct.is_none() || streams.len() >= data_streams { continue; }
                        let root = root.clone();
                        let direct = direct.clone();
                        let private = private.clone();
                        streams.spawn(async move {
                            super::with_authority(&root,cluster::Role::Worker,incoming.peer, |origin| {
                                cluster::connectivity::forward(incoming.stream, |socket| cluster::ingress::serve(root.clone(),socket,direct,private,Some(origin)))
                            }).await
                        });
                    }
                }
            };
            streams.shutdown().await;
            Network::finish(Some(network), result).await
        });
        Ok(Self { peer, stop, task })
    }

    pub fn ingress(&self) -> io::Result<crate::node::Ingress> {
        self.check()?;
        Ok(crate::node::Ingress::Libp2p {
            version: versions::CLUSTER,
            peer: self.peer,
            connected: true,
        })
    }

    pub fn check(&self) -> io::Result<()> {
        if self.task.is_finished() {
            Err(io::Error::other("worker peer task stopped"))
        } else {
            Ok(())
        }
    }

    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop.cancel();
        (&mut self.task).await.map_err(io::Error::other)?
    }
}

fn report_stream(result: Result<io::Result<()>, tokio::task::JoinError>, failures: &mut usize) {
    if let Err(error) = result.map_err(io::Error::other).and_then(|value| value) {
        if *failures < 16 {
            eprintln!(
                "worker peer stream: {}",
                error.to_string().chars().take(512).collect::<String>()
            );
        }
        *failures = failures.saturating_add(1);
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}
