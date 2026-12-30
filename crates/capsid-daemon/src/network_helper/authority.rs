use std::{io::Write as _, path::PathBuf, time::Duration};

use capsid_client::Client;
use capsid_core::files;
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

    certificate: PathBuf,
}

impl Leader {
    // The certificate that programs have to trust goes into a file, where the
    // supervisor finds it.
    pub(crate) fn new(context: Context, certificate: PathBuf) -> Self {
        Self {
            client: Client::new(context.api_socket),
            owner: context.owner,
            certificate,
        }
    }
}

impl Authority for Leader {
    async fn ask(&self, ask: Ask) -> Result<Answer> {
        let question = Question {
            owner: self.owner,
            ask,
        };
        let answer = with_deadline(
            ANSWER_TIMEOUT,
            "egress authority",
            self.client.post(route::EGRESS_LOCAL, &question),
        )
        .await??;
        if let Answer::Lease {
            terms: Some(terms), ..
        } = &answer
            && let Some(certificate) = &terms.certificate
        {
            files::atomic_write(&self.certificate, |file| {
                file.write_all(certificate.as_bytes())
            })?;
        }
        Ok(answer)
    }
}
