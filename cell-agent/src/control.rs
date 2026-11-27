use std::time::Duration;

use cell_guest::{
    ACCEPT_POLL, Result,
    transport::{Stream, Transport},
};
use cell_protocol::{
    ErrorReport, GuestAction, GuestRequest, GuestResponse, VERSION, boot::BootConfig,
    checkpoint::Action, ports, read_frame, write_frame,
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
            forwarding: Forwarding::start(transport, &boot.tcp_ports, agent.attempt().to_owned())?,
            sessions: sessions::Service::start(
                transport,
                agent.session_registry().clone(),
                agent.attempt().to_owned(),
            )?,
            copy: copy::Service::start(transport, agent.attempt().to_owned())?,
        })
    }

    fn update(&mut self, agent: &Agent) -> Result<()> {
        self.forwarding.check()?;
        self.sessions.check()?;
        self.copy.check()?;
        self.copy.set_owner(agent.copy_owner()?)?;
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
    pub fn start(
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

    pub fn serve(&mut self) -> Result<()> {
        let listener = self.transport.listen(ports::GUEST)?;
        println!("CELL_AGENT_READY version={VERSION}");
        while !self.agent.tick()? {
            self.update()?;
            if let Some(mut stream) = listener.accept_within(ACCEPT_POLL)?
                && let Err(error) = self.respond(&mut stream)
            {
                eprintln!("guest request failed: {}", error.report());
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
        let request: GuestRequest = read_frame(stream)?;
        self.prepare_checkpoint(&request)?;
        let result = self.agent.handle(request);
        if self.agent.is_checkpointing() {
            self.attachments = None;
        } else if self.attachments.is_none() {
            self.attachments = Some(Attachments::start(self.boot, self.transport, self.agent)?);
        }

        self.update()?;
        write_frame(
            stream,
            &GuestResponse {
                version: VERSION,
                attempt_id: self.agent.attempt().to_owned(),
                result,
            },
        )?;
        Ok(())
    }

    // Attachments hold guest sockets open; a checkpoint must close them before
    // quiescing and reopen them when the barrier is released.
    fn prepare_checkpoint(&mut self, request: &GuestRequest) -> Result<()> {
        if request.version != VERSION || request.attempt_id != self.agent.attempt() {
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
