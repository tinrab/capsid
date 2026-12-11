use std::{
    io::{Read, Write},
    time::Duration,
};

use capsid_core::Category;
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    durable::{Commit, SEQUENCE_HEADER, SandboxSeat},
    guest::{
        PATH_PREFIX, STORAGE_ALARM_PATH, STORAGE_COMMITS_PATH, STORAGE_DATABASE_PATH,
        STORAGE_SEAT_PATH,
    },
    ports,
};
use serde::Serialize;

use crate::storage::{Host, Loaded};

// A claim at the replicas and a database's copy may take a while; a worker
// that says nothing this long is taken as gone.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

const MAX_HEADERS: usize = 64;

// The worker's guest gateway, which this agent reaches through its host
// channel, as an application's requests to the guest API do.
pub(crate) struct Gateway {
    transport: Transport,
}

struct Reply {
    status: u16,

    sequence: Option<u64>,

    body: Vec<u8>,
}

#[derive(Serialize)]
struct NotedAlarm {
    time: Option<u64>,
}

impl Gateway {
    pub(crate) fn new(transport: Transport) -> Self {
        Self { transport }
    }

    // Sends one request and reads the answer to the end; the gateway closes
    // each connection after one answer.
    fn request(&self, method: &str, path: &str, body: &[u8], kind: &str) -> Result<Reply> {
        let mut stream = self.transport.connect(ports::GUEST_API)?;
        stream.set_read_timeout(Some(READ_TIMEOUT))?;
        let head = format!(
            "{method} {PATH_PREFIX}{path} HTTP/1.1\r\nhost: capsid\r\nconnection: close\r\ncontent-type: {kind}\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes())?;
        stream.write_all(body)?;
        stream.flush()?;
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer)?;

        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut response = httparse::Response::new(&mut headers);
        let length = match response.parse(&answer) {
            Ok(httparse::Status::Complete(length)) => length,
            Ok(httparse::Status::Partial) => {
                return Err(Error::busy("the worker's answer ended early"));
            }
            Err(error) => {
                return Err(Error::internal("the worker's answer did not parse").with_source(error));
            }
        };
        let header = |name: &str| {
            response
                .headers
                .iter()
                .find(|header| header.name.eq_ignore_ascii_case(name))
                .map(|header| String::from_utf8_lossy(header.value).trim().to_owned())
        };
        let sequence = header(SEQUENCE_HEADER)
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|error| Error::internal("invalid commit sequence").with_source(error))?;
        let status = response.code.unwrap_or_default();
        let mut body = answer[length..].to_vec();
        if let Some(declared) = header("content-length") {
            let declared = declared
                .parse::<usize>()
                .map_err(|error| Error::internal("invalid content length").with_source(error))?;
            if body.len() < declared {
                return Err(Error::busy("the worker's answer ended early"));
            }

            body.truncate(declared);
        }
        Ok(Reply {
            status,
            sequence,
            body,
        })
    }
}

// An answer that is no success as the error it carries.
fn success(reply: Reply) -> Result<Reply> {
    if (200..300).contains(&reply.status) {
        return Ok(reply);
    }

    let message = String::from_utf8_lossy(&reply.body).trim().to_owned();
    Err(Error::failure(
        Category::from_status(reply.status),
        format!("the worker answered {}: {message}", reply.status),
    ))
}

impl Host for Gateway {
    fn seat(&self) -> Result<SandboxSeat> {
        let reply = success(self.request("GET", STORAGE_SEAT_PATH, &[], "text/plain")?)?;
        Ok(serde_json::from_slice(&reply.body)?)
    }

    fn load(&self) -> Result<Loaded> {
        let reply = self.request("GET", STORAGE_DATABASE_PATH, &[], "text/plain")?;
        // Nothing stored answers 404 with the sequence to follow; a 404
        // without it is a sandbox the worker doesn't know.
        if reply.status == 404
            && let Some(sequence) = reply.sequence
        {
            return Ok(Loaded {
                database: None,
                sequence,
            });
        }

        let reply = success(reply)?;
        let sequence = reply
            .sequence
            .ok_or_else(|| Error::internal("the worker sent a database without its sequence"))?;
        Ok(Loaded {
            database: Some(reply.body),
            sequence,
        })
    }

    fn commit(&self, commit: &Commit) -> Result<()> {
        success(self.request(
            "POST",
            STORAGE_COMMITS_PATH,
            &commit.encode()?,
            "application/octet-stream",
        )?)?;
        Ok(())
    }

    fn note_alarm(&self, time: Option<u64>) -> Result<()> {
        let body = serde_json::to_vec(&NotedAlarm { time })?;
        success(self.request("PUT", STORAGE_ALARM_PATH, &body, "application/json")?)?;
        Ok(())
    }

    fn deliver_alarm(&self) -> Result<u16> {
        Ok(self
            .request("POST", STORAGE_ALARM_PATH, &[], "text/plain")?
            .status)
    }
}
