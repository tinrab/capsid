use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, mem,
    os::unix::net::UnixStream,
    time::Duration,
};

use zeroize::{Zeroize, Zeroizing};

use crate::{
    domain::{self, AttemptId, InstanceId, InstanceSpec},
    error::{Error, Result},
    private_network::Attachment,
    versions,
};

pub use crate::domain::SecretBindings as Bindings;

pub fn validate_bindings(bindings: &Bindings, ordinary: &BTreeMap<String, String>) -> Result<()> {
    if bindings.len().saturating_add(ordinary.len()) > 128 {
        return Err(Error::invalid(
            "combined application environment exceeds 128 entries",
        ));
    }

    for (name, reference) in bindings {
        if name.is_empty() || name.len() > 128 || name.contains(['=', '\0']) {
            return Err(Error::invalid("invalid secret environment name"));
        }

        if ordinary.contains_key(name) {
            return Err(Error::invalid(
                "secret and ordinary environment names overlap",
            ));
        }
        if reference.id.is_nil() || reference.revision.get() > i64::MAX as u64 {
            return Err(Error::invalid("invalid secret environment reference"));
        }
    }
    Ok(())
}

pub struct LaunchEnvironment {
    values: BTreeMap<String, String>,
}

impl LaunchEnvironment {
    pub(crate) fn new(ordinary: &BTreeMap<String, String>) -> Self {
        Self {
            values: ordinary.clone(),
        }
    }

    pub(crate) fn insert_secret(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        if bytes.len() > 4096 || bytes.contains(&0) {
            return Err(Error::invalid(
                "secret environment value exceeds 4096 bytes or contains NUL",
            ));
        }

        let value = std::str::from_utf8(bytes)
            .map_err(|_| Error::invalid("secret environment values must be UTF-8"))?;
        self.values.insert(name.to_owned(), value.to_owned());
        Ok(())
    }

    pub fn expose(&self) -> &BTreeMap<String, String> {
        &self.values
    }

    pub(crate) fn configure_proxy(&mut self, endpoint: &str, private: Option<&Attachment>) {
        for key in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "http_proxy",
            "https_proxy",
            "NO_PROXY",
            "no_proxy",
            "ALL_PROXY",
            "all_proxy",
            "CELL_BROKER_URL",
        ] {
            if let Some(mut old) = self.values.remove(key) {
                old.zeroize();
            }
        }

        for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
            self.values.insert(key.into(), format!("http://{endpoint}"));
        }

        let mut bypass = BTreeSet::from(["127.0.0.1", "172.30.0.1", "localhost"]);
        for permission in private.into_iter().flat_map(|attachment| &attachment.allow) {
            bypass.insert(permission.service.as_str());
        }

        let bypass = bypass.into_iter().collect::<Vec<_>>().join(",");
        for key in ["NO_PROXY", "no_proxy"] {
            self.values.insert(key.into(), bypass.clone());
        }

        self.configure_broker(endpoint);
    }

    pub(crate) fn configure_broker(&mut self, endpoint: &str) {
        if let Some(mut old) = self.values.remove("CELL_BROKER_URL") {
            old.zeroize();
        }

        self.values.insert(
            "CELL_BROKER_URL".into(),
            format!("http://{endpoint}/broker"),
        );
    }

    pub(crate) fn validate_launch(
        &self,
        argv: &[String],
        settings: &cell_protocol::ProcessSettings,
        workspaces: &[cell_protocol::workspace::RequiredMount],
    ) -> Result<()> {
        domain::validate_application_input(argv, &self.values)?;
        if argv.is_empty() || argv[0].is_empty() {
            return Err(Error::invalid("invalid application command"));
        }

        settings.validate()?;
        let mut request = cell_protocol::GuestRequest {
            version: cell_protocol::VERSION,
            attempt_id: "00000000-0000-0000-0000-000000000000".to_owned(),
            request_id: "main-launch".to_owned(),
            action: cell_protocol::GuestAction::Launch {
                workspaces: workspaces.to_vec(),
                argv: argv.to_vec(),
                env: self.values.clone(),
                settings: settings.clone(),
            },
        };
        let mut frame = Zeroizing::new(Vec::new());
        let result = cell_protocol::write_frame(&mut *frame, &request);
        if let cell_protocol::GuestAction::Launch { env, .. } = &mut request.action {
            for value in env.values_mut() {
                value.zeroize();
            }
        }
        result.map_err(|_| {
            Error::invalid("resolved application launch exceeds the guest frame limit")
        })
    }
}

impl fmt::Debug for LaunchEnvironment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LaunchEnvironment([redacted])")
    }
}

impl Drop for LaunchEnvironment {
    fn drop(&mut self) {
        for value in self.values.values_mut() {
            value.zeroize();
        }
    }
}

#[derive(serde::Serialize)]
struct Outgoing<'a> {
    version: u32,
    instance: InstanceId,
    attempt: AttemptId,
    env: &'a BTreeMap<String, String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming {
    version: u32,
    instance: InstanceId,
    attempt: AttemptId,
    env: BTreeMap<String, String>,
}

impl Drop for Incoming {
    fn drop(&mut self) {
        for value in self.env.values_mut() {
            value.zeroize();
        }
    }
}

pub(crate) fn send_launch_environment(
    writer: &mut UnixStream,
    instance: InstanceId,
    attempt: AttemptId,
    environment: &LaunchEnvironment,
) -> Result<()> {
    writer.set_write_timeout(Some(Duration::from_secs(2)))?;
    cell_protocol::write_frame(
        writer,
        &Outgoing {
            version: versions::CLUSTER,
            instance,
            attempt,
            env: environment.expose(),
        },
    )
    .map_err(|_| Error::internal("private secret handoff could not be sent"))
}

pub(crate) fn receive_launch_environment(
    reader: &mut UnixStream,
    instance: InstanceId,
    attempt: AttemptId,
    spec: &InstanceSpec,
) -> Result<LaunchEnvironment> {
    use std::io::Read;
    reader.set_read_timeout(Some(Duration::from_secs(2)))?;
    let incoming: Incoming = cell_protocol::read_frame(reader)
        .map_err(|_| Error::invalid("invalid private secret handoff"))?;
    let mut extra = [0];
    if reader
        .read(&mut extra)
        .map_err(|_| Error::invalid("private secret handoff did not finish"))?
        != 0
    {
        return Err(Error::invalid("private secret handoff has trailing bytes"));
    }
    validate_incoming(incoming, instance, attempt, spec)
}

pub(crate) fn encode_launch_environment(
    instance: InstanceId,
    attempt: AttemptId,
    environment: &LaunchEnvironment,
) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(&Outgoing {
        version: versions::CLUSTER,
        instance,
        attempt,
        env: environment.expose(),
    })
    .map_err(|_| Error::internal("secret delivery encoding failed"))?;
    if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
        return Err(Error::invalid("secret delivery exceeds the frame limit"));
    }
    Ok(bytes)
}

pub(crate) fn decode_launch_environment(
    bytes: &[u8],
    instance: InstanceId,
    attempt: AttemptId,
    spec: &InstanceSpec,
) -> Result<LaunchEnvironment> {
    if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
        return Err(Error::invalid("secret delivery exceeds the frame limit"));
    }

    let incoming =
        serde_json::from_slice(bytes).map_err(|_| Error::invalid("invalid secret delivery"))?;
    validate_incoming(incoming, instance, attempt, spec)
}

fn validate_incoming(
    mut incoming: Incoming,
    instance: InstanceId,
    attempt: AttemptId,
    spec: &InstanceSpec,
) -> Result<LaunchEnvironment> {
    if incoming.version != versions::CLUSTER
        || incoming.instance != instance
        || incoming.attempt != attempt
    {
        return Err(Error::invalid(
            "private secret handoff has the wrong identity",
        ));
    }

    validate_bindings(&spec.secret_environment, &spec.env)?;
    if incoming.env.len() != spec.env.len() + spec.secret_environment.len()
        || spec
            .env
            .iter()
            .any(|(name, value)| incoming.env.get(name) != Some(value))
        || spec
            .secret_environment
            .keys()
            .any(|name| !incoming.env.contains_key(name))
    {
        return Err(Error::invalid(
            "private secret handoff does not match the retained environment",
        ));
    }

    let environment = LaunchEnvironment {
        values: mem::take(&mut incoming.env),
    };
    environment.validate_launch(&spec.argv, &spec.process, &[])?;
    Ok(environment)
}
