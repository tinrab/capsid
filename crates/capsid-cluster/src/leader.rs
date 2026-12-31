use capsid_client::Attachment;
use capsid_cluster_protocol::{API_PROTOCOL, Route};
use capsid_error::Result;
use capsid_guest_gateway::{
    GuestCall, GuestReply,
    api::{ApiReply, ApiRequest, ApiSender},
    calls::InSession,
    leader::{Answering, Leader},
};
use capsid_host::StateRoot;
use capsid_membership::{MemberLink, load_membership};
use capsid_model::cluster::{Role, WorkerSession};
use tokio::sync::watch;

use crate::polling::current_session;

// The leader as the guests of an enrolled worker reach it.
pub(crate) struct LinkedLeader {
    root: StateRoot,

    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,
}

impl LinkedLeader {
    pub(crate) fn new(
        root: StateRoot,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        Self {
            root,
            link,
            session,
        }
    }

    fn in_session<T>(&self, asked: T) -> Result<InSession<T>> {
        Ok(InSession {
            session: current_session(&self.session)?,
            asked,
        })
    }
}

impl Leader for LinkedLeader {
    fn answer(&self, call: GuestCall) -> Answering<'_, GuestReply> {
        Box::pin(async move { self.link.call(&self.in_session(call)?).await })
    }

    fn request(&self, request: ApiRequest) -> Answering<'_, ApiReply> {
        Box::pin(async move { self.link.call(&self.in_session(request)?).await })
    }

    fn connect(&self, sender: ApiSender) -> Answering<'_, Attachment> {
        Box::pin(async move {
            let member = load_membership(&self.root, Role::Worker)?;
            let head = self.in_session(sender)?;
            let stream = self
                .link
                .upgrade(&member, Route::GuestApi, API_PROTOCOL, &head)
                .await?;
            Ok(Box::new(stream) as Attachment)
        })
    }
}
