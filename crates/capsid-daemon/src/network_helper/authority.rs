use std::time::Duration;

use capsid_client::Client;
use capsid_egress::{
    Result,
    gateway::{Authority, Context},
    lease::{Answer, Ask, Owner, Question},
};
use capsid_host::with_deadline;
use capsid_model::api::route;

const ANSWER_TIMEOUT: Duration = Duration::from_secs(3);

// The leader, asked through the worker's socket.
pub(crate) struct Leader {
    client: Client,

    owner: Owner,
}

impl Leader {
    pub(crate) fn new(context: Context) -> Self {
        Self {
            client: Client::new(context.api_socket),
            owner: context.owner,
        }
    }
}

impl Authority for Leader {
    async fn ask(&self, ask: Ask) -> Result<Answer> {
        let question = Question {
            owner: self.owner,
            ask,
        };
        Ok(with_deadline(
            ANSWER_TIMEOUT,
            "egress authority",
            self.client.post(route::EGRESS_LOCAL, &question),
        )
        .await??)
    }
}
