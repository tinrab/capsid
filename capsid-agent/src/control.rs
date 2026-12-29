use std::time::Duration;

use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_guest::{
    Acceptor, Result,
    transport::{Stream, Transport, Wait},
};
use capsid_protocol::{
    GuestRequest, GuestResponse, GuestResult, VERSION, Versioned, boot::BootConfig, console,
    decode_frame, ports, read_frame_body, write_frame,
};

use crate::{agent::Agent, copy, forwarding::Forwarding, sessions};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// How often the agent looks after its programs, and how often while they need
// nothing. In a gVisor sandbox each time costs a lot.
const TICK_INTERVAL: Duration = Duration::from_millis(10);

const REST_INTERVAL: Duration = Duration::from_millis(100);

struct Attachments {
    forwarding: Forwarding,

    sessions: sessions::Service,

    copy: copy::Service,
}

impl Attachments {
    fn start(boot: &BootConfig, transport: &Transport, agent: &Agent) -> Result<Self> {
        Ok(Self {
            forwarding: Forwarding::start(
                transport,
                &boot.tcp_ports,
                agent.attempt(),
                agent.carried().clone(),
            )?,
            sessions: sessions::Service::start(
                transport,
                agent.session_registry().clone(),
                agent.attempt(),
            )?,
            copy: copy::Service::start(transport, agent.attempt())?,
        })
    }

    fn update(&mut self, agent: &Agent) -> Result<()> {
        self.forwarding.check()?;
        self.sessions.check()?;
        self.copy.check()?;
        self.copy.set_owner(agent.copy_owner()?);
        self.copy.set_outputs(agent.finished_outputs());
        self.forwarding.set_ready(agent.publication_ready());
        self.forwarding.set_active(agent.forwarding_active());
        Ok(())
    }
}

pub(crate) struct Control<'a> {
    boot: &'a BootConfig,

    transport: &'a Transport,

    agent: &'a mut Agent,

    attachments: Option<Attachments>,
}

impl<'a> Control<'a> {
    pub(crate) fn start(
        boot: &'a BootConfig,
        transport: &'a Transport,
        agent: &'a mut Agent,
    ) -> Result<Self> {
        let attachments = Some(Attachments::start(boot, transport, agent)?);
        Ok(Self {
            boot,
            transport,
            agent,
            attachments,
        })
    }

    pub(crate) fn serve(&mut self) -> Result<()> {
        let mut listener = self.transport.listen(ports::GUEST)?;
        println!("{} version={VERSION}", console::AGENT_READY);
        let mut acceptor = Acceptor::new("guest control");
        loop {
            let interval = if self.agent.at_rest() {
                REST_INTERVAL
            } else {
                TICK_INTERVAL
            };
            let stream = acceptor.admit(listener.accept(Wait::Within(interval)));
            // The answer to a request counts what ended until now.
            let over = self.agent.tick()?;
            self.update()?;
            if let Some(mut stream) = stream
                && let Err(error) = self.respond(&mut stream)
            {
                diagnostic::warning!("guest request failed: {}", error.report());
            }

            if over {
                break;
            }
        }

        self.attachments = None;
        Ok(())
    }

    fn update(&mut self) -> Result<()> {
        match &mut self.attachments {
            Some(attachments) => attachments.update(self.agent),
            None => Ok(()),
        }
    }

    fn respond(&mut self, stream: &mut Stream) -> Result<()> {
        stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
        stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
        let body = read_frame_body(stream)?;
        let Versioned { version } = decode_frame(&body)?;
        if version != VERSION {
            write_frame(
                stream,
                &GuestResponse {
                    version: VERSION,
                    attempt_id: self.agent.attempt(),
                    result: GuestResult::Error {
                        category: Category::Unsupported,
                        message: format!(
                            "this guest agent speaks guest protocol {VERSION} and the host sent {version}"
                        ),
                    },
                },
            )?;
            return Ok(());
        }

        let request: GuestRequest = decode_frame(&body)?;
        let attempt = self.agent.attempt();
        let result = self.agent.handle(request);
        // What was attached to the source of a capture doesn't belong to the
        // attempt that was restored from it.
        if self.agent.attempt() != attempt {
            self.attachments = None;
        }

        if self.attachments.is_none() && !self.agent.is_checkpointing() {
            self.attachments = Some(Attachments::start(self.boot, self.transport, self.agent)?);
        }

        self.update()?;
        write_frame(
            stream,
            &GuestResponse {
                version: VERSION,
                attempt_id: self.agent.attempt(),
                result,
            },
        )?;
        Ok(())
    }
}
