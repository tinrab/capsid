use std::time::Duration;

use capsid_core::OCTET_STREAM;
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    durable::{Commit, NotedAlarm, SEQUENCE_HEADER, SandboxSeat},
    guest::{STORAGE_ALARM_PATH, STORAGE_COMMITS_PATH, STORAGE_DATABASE_PATH, STORAGE_SEAT_PATH},
    time::UnixMillis,
};

use crate::{
    guest_api::{Reply, Request},
    storage::{Host, Loaded},
};

// A claim at the replicas and a database's copy may take a while; a worker
// that says nothing this long is taken as gone.
const REPLY_TIMEOUT: Duration = Duration::from_secs(60);

// The worker's guest gateway, which this agent reaches through its host
// channel, as an application's requests to the guest API do.
pub(crate) struct Gateway {
    transport: Transport,
}

impl Gateway {
    pub(crate) fn new(transport: Transport) -> Self {
        Self { transport }
    }

    fn request(&self, method: &str, path: &str, body: &[u8], kind: &str) -> Result<Reply> {
        let request = Request {
            method,
            path,
            content_type: kind,
            body,
            timeout: REPLY_TIMEOUT,
            // The worker is trusted, and a database may be larger than its
            // class now allows.
            max_reply_bytes: u64::MAX,
        };
        request.send(&self.transport)
    }
}

fn sequence(reply: &Reply) -> Result<Option<u64>> {
    reply
        .header(SEQUENCE_HEADER)
        .map(str::parse::<u64>)
        .transpose()
        .map_err(|error| Error::internal("invalid commit sequence").with_source(error))
}

impl Host for Gateway {
    fn seat(&self) -> Result<SandboxSeat> {
        let reply = self
            .request("GET", STORAGE_SEAT_PATH, &[], "text/plain")?
            .success()?;
        Ok(serde_json::from_slice(&reply.body)?)
    }

    fn load(&self) -> Result<Loaded> {
        let reply = self.request("GET", STORAGE_DATABASE_PATH, &[], "text/plain")?;
        // Nothing stored answers 404 with the sequence to follow; a 404
        // without it is a sandbox the worker doesn't know.
        if reply.status == 404
            && let Some(sequence) = sequence(&reply)?
        {
            return Ok(Loaded {
                database: None,
                sequence,
            });
        }

        let reply = reply.success()?;
        let sequence = sequence(&reply)?
            .ok_or_else(|| Error::internal("the worker sent a database without its sequence"))?;
        Ok(Loaded {
            database: Some(reply.body),
            sequence,
        })
    }

    fn commit(&self, commit: &Commit) -> Result<()> {
        self.request(
            "POST",
            STORAGE_COMMITS_PATH,
            &commit.encode()?,
            OCTET_STREAM,
        )?
        .success()?;
        Ok(())
    }

    fn note_alarm(&self, alarm_at: Option<UnixMillis>) -> Result<()> {
        let body = serde_json::to_vec(&NotedAlarm { alarm_at })?;
        self.request("PUT", STORAGE_ALARM_PATH, &body, "application/json")?
            .success()?;
        Ok(())
    }

    fn deliver_alarm(&self) -> Result<u16> {
        Ok(self
            .request("POST", STORAGE_ALARM_PATH, &[], "text/plain")?
            .status)
    }
}
