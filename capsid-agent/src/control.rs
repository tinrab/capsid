use std::time::Duration;

use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_guest::{
    ACCEPT_INTERVAL, Acceptor, Result,
    transport::{Stream, Transport},
};
use capsid_protocol::{
    GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION, Versioned, boot::BootConfig,
    checkpoint::Action, console, decode_frame, ports, read_frame_body, write_frame,
};

use crate::{agent::Agent, copy, forwarding::Forwarding, sessions};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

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
        let mut relistened = false;
        while !self.agent.tick()? {
            self.update()?;
            if let Some(mut stream) = acceptor.admit(listener.accept_within(ACCEPT_INTERVAL))
                && let Err(error) = self.respond(&mut stream)
            {
                diagnostic::warning!("guest request failed: {}", error.report());
            }

            if self.agent.is_quiesced() && !relistened {
                listener = self.transport.relisten(listener, ports::GUEST)?;
            }

            relistened = self.agent.is_quiesced();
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
        self.prepare_checkpoint(&request)?;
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

    // Attachments hold guest sockets open. Where those can't be saved, they must
    // close before a checkpoint quiesces, and open when its barrier is released.
    fn prepare_checkpoint(&mut self, request: &GuestRequest) -> Result<()> {
        if self.transport.outlives_capture() || request.attempt_id != self.agent.attempt() {
            return Ok(());
        }

        match &request.action {
            GuestAction::Checkpoint {
                action: Action::Prepare { .. },
                ..
            } => self.attachments = None,
            GuestAction::Checkpoint {
                action: Action::Resume { .. } | Action::Cancel { .. },
                ..
            } if self.attachments.is_none() => {
                self.attachments = Some(Attachments::start(self.boot, self.transport, self.agent)?);
            }
            _ => {}
        }
        Ok(())
    }
}
