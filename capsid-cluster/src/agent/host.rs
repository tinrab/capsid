use std::time::Duration;

use capsid_cluster_protocol::HostEnrollment;
use capsid_core::{Category, ErrorReport, IgnoreNotFound, diagnostic, diagnostic::Repeated};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, remove_synced};
use capsid_identity::{
    Certificate, ControlTransport, Identity, Info, Membership, SigningRequest, private_read,
};
use capsid_membership::MemberLink;
use capsid_model::{cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use capsid_worker::{Host, HostBudget};
use capsid_worker_journal::WorkerJournal;
use tokio::time;
use tokio_util::sync::CancellationToken;

use crate::{
    agent::{Agent, Reach, Services, Settings, offered},
    controllers::controller_credentials,
};

const RETRY_INTERVAL: Duration = Duration::from_secs(1);

// The worker a daemon runs beside its controller. It is a member of the
// cluster like any other, and the controller vouches for it instead of an
// operator with a token.
pub struct HostWorker {
    root: StateRoot,

    settings: Settings,

    services: Services,
}

impl HostWorker {
    // Reconciles the host's instances from here on, before any controller
    // answers. `None` on a host that can run nothing.
    pub async fn open(
        mut host: Host,
        settings: Settings,
        budget: HostBudget,
    ) -> Result<Option<Self>> {
        if let Err(error) = offered(&mut host.drivers) {
            diagnostic::warning!(
                "this host runs no instances, only a controller: {}",
                error.report()
            );
            return Ok(None);
        }

        let root = host.root.clone();
        let link = MemberLink::new(root.clone(), Role::Worker);
        let services = Services::start(
            host,
            link,
            Reach::Controller,
            None,
            Some(budget),
            settings.edge.as_ref(),
        )
        .await?;
        Ok(Some(Self {
            root,
            settings,
            services,
        }))
    }

    pub fn start(self) -> ServiceTask<Error> {
        ServiceTask::spawn("worker", move |stop| async move {
            let result = self.serve(&stop).await;
            self.services.shutdown().await.and(result)
        })
    }

    async fn serve(&self, stop: &CancellationToken) -> Result<()> {
        let mut errors = Repeated::default();
        let mut replace = false;
        loop {
            let enrolled = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                enrolled = enroll(&self.root, replace) => enrolled,
            };
            let error = match enrolled {
                Ok(()) => match self.session(stop).await {
                    Ok(()) => return Ok(()),
                    Err(error) => {
                        // The certificate expired or the registry does not
                        // know it; a revoked worker gets no other.
                        replace = error.category() == Category::PermissionDenied;
                        error
                    }
                },
                Err(error) if error.category() == Category::PermissionDenied => {
                    diagnostic::error!("this host's worker stopped: {}", error.report());
                    stop.cancelled().await;
                    return Ok(());
                }
                Err(error) => error,
            };
            self.services.check()?;
            errors.update("worker", Some(error.report().to_string()));
            tokio::select! {
                () = stop.cancelled() => return Ok(()),
                () = time::sleep(RETRY_INTERVAL) => {}
            }
        }
    }

    async fn session(&self, stop: &CancellationToken) -> Result<()> {
        let mut agent = Agent::start(
            &self.root,
            self.services.link.clone(),
            Reach::Controller,
            self.settings.clone(),
        )?;
        agent.run(&self.services, stop).await
    }
}

// Gets the host's worker a certificate, unless it has one from this cluster
// that still holds.
async fn enroll(root: &StateRoot, replace: bool) -> Result<()> {
    let identity = Identity::load(root)?;
    if !replace
        && private_read::<Membership>(&root.membership())
            .ignore_not_found()?
            .is_some_and(|membership| holds(&membership, &identity.info))
    {
        return Ok(());
    }

    let mut journal = WorkerJournal::open(&root.worker_db())?;
    journal.join_cluster(
        identity.info.id,
        &ContentDigest::of(identity.info.ca_certificate.as_bytes()),
        Role::Worker,
    )?;
    drop(journal);

    // The controller beside the worker carries its peer traffic, so the
    // worker has no peer identity of its own.
    let cluster = Info {
        control_transport: ControlTransport::Tcp,
        libp2p: None,
        ..identity.info.clone()
    };
    let key = SigningRequest::generate()?;
    let controller = controller_credentials(&identity)?;
    let certificate: Certificate = capsid_cluster_protocol::call(
        root,
        &cluster,
        Some(controller.credentials()),
        &HostEnrollment { csr: key.csr },
    )
    .await?;
    let member = &certificate.member;
    if member.cluster != cluster.id || member.node != identity.node || member.role != Role::Worker {
        return Err(Error::conflict(
            "enrollment certificate does not match this host",
        ));
    }

    let membership = Membership {
        cluster,
        key: key.key,
        certificate,
    };
    remove_synced(&root.renewal_pending()).ignore_not_found()?;
    Ok(capsid_host::atomic_json(&root.membership(), &membership)?)
}

fn holds(membership: &Membership, cluster: &Info) -> bool {
    membership.cluster.id == cluster.id
        && membership.cluster.ca_certificate == cluster.ca_certificate
        && membership.certificate.member.expires_at > UnixMillis::now()
}
