use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::Read as _,
    mem,
    os::unix::net::UnixStream,
    time::Duration,
};

use capsid_model::{AttemptId, InstanceId, InstanceSpec, private_network::Attachment, versions};
use capsid_protocol::{
    GuestAction, GuestRequest, MAX_FRAME_BYTES, ProcessSettings, VERSION,
    identity::Delivery,
    network::{self, BROKER_URL},
    read_frame, validate_process_input,
    workspace::RequiredMount,
    write_frame,
};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use crate::error::{Error, Result};

const TRANSFER_TIMEOUT: Duration = Duration::from_secs(2);

const MAX_SECRET_VALUE_BYTES: usize = 4096;

pub struct LaunchEnvironment {
    values: BTreeMap<String, String>,
}

impl LaunchEnvironment {
    pub fn new(ordinary: &BTreeMap<String, String>) -> Self {
        Self {
            values: ordinary.clone(),
        }
    }

    pub fn insert_secret(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        if bytes.len() > MAX_SECRET_VALUE_BYTES || bytes.contains(&0) {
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

    pub fn configure_proxy(&mut self, endpoint: &str, private: Option<&Attachment>) {
        for key in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "http_proxy",
            "https_proxy",
            "NO_PROXY",
            "no_proxy",
            "ALL_PROXY",
            "all_proxy",
        ] {
            if let Some(mut old) = self.values.remove(key) {
                old.zeroize();
            }
        }

        for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
            self.values.insert(key.into(), format!("http://{endpoint}"));
        }

        let mut bypass = BTreeSet::from(["127.0.0.1", network::HOST_ADDRESS, "localhost"]);
        for permission in private.into_iter().flat_map(|attachment| &attachment.allow) {
            bypass.insert(permission.service.as_str());
        }

        let bypass = bypass.into_iter().collect::<Vec<_>>().join(",");
        for key in ["NO_PROXY", "no_proxy"] {
            self.values.insert(key.into(), bypass.clone());
        }

        self.configure_broker(endpoint);
    }

    pub fn configure_broker(&mut self, endpoint: &str) {
        if let Some(mut old) = self.values.remove(BROKER_URL) {
            old.zeroize();
        }

        self.values
            .insert(BROKER_URL.into(), format!("http://{endpoint}/broker"));
    }

    pub fn validate_launch(
        &self,
        argv: &[String],
        settings: &ProcessSettings,
        workspaces: &[RequiredMount],
    ) -> Result<()> {
        validate_process_input(argv, &self.values)?;
        if argv.is_empty() || argv[0].is_empty() {
            return Err(Error::invalid("invalid application command"));
        }

        settings.validate()?;
        let mut request = GuestRequest {
            version: VERSION,
            attempt_id: AttemptId::new(),
            request_id: "main-launch".to_owned(),
            action: GuestAction::Launch {
                workspaces: workspaces.to_vec(),
                argv: argv.to_vec(),
                env: self.values.clone(),
                settings: settings.clone(),
                identity: Delivery::default(),
            },
        };
        let mut frame = Zeroizing::new(Vec::new());
        let result = write_frame(&mut *frame, &request);
        if let GuestAction::Launch { env, .. } = &mut request.action {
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

#[derive(Serialize)]
struct Outgoing<'a> {
    version: u32,
    instance: InstanceId,
    attempt: AttemptId,
    env: &'a BTreeMap<String, String>,
}

#[derive(Deserialize)]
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

pub fn send_launch_environment(
    writer: &mut UnixStream,
    instance: InstanceId,
    attempt: AttemptId,
    environment: &LaunchEnvironment,
) -> Result<()> {
    writer.set_write_timeout(Some(TRANSFER_TIMEOUT))?;
    write_frame(
        writer,
        &Outgoing {
            version: versions::CLUSTER_PROTOCOL,
            instance,
            attempt,
            env: environment.expose(),
        },
    )
    .map_err(|_| Error::internal("private secret handoff could not be sent"))
}

pub fn receive_launch_environment(
    reader: &mut UnixStream,
    instance: InstanceId,
    attempt: AttemptId,
    spec: &InstanceSpec,
) -> Result<LaunchEnvironment> {
    reader.set_read_timeout(Some(TRANSFER_TIMEOUT))?;
    let incoming: Incoming =
        read_frame(reader).map_err(|_| Error::invalid("invalid private secret handoff"))?;
    let mut extra = [0];
    if reader
        .read(&mut extra)
        .map_err(|_| Error::invalid("private secret handoff did not finish"))?
        != 0
    {
        return Err(Error::invalid("private secret handoff has trailing bytes"));
    }
    launch_environment(incoming, instance, attempt, spec)
}

pub fn encode_launch_environment(
    instance: InstanceId,
    attempt: AttemptId,
    environment: &LaunchEnvironment,
) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(&Outgoing {
        version: versions::CLUSTER_PROTOCOL,
        instance,
        attempt,
        env: environment.expose(),
    })
    .map_err(|_| Error::internal("secret delivery encoding failed"))?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Error::invalid("secret delivery exceeds the frame limit"));
    }
    Ok(bytes)
}

pub fn decode_launch_environment(
    bytes: &[u8],
    instance: InstanceId,
    attempt: AttemptId,
    spec: &InstanceSpec,
) -> Result<LaunchEnvironment> {
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Error::invalid("secret delivery exceeds the frame limit"));
    }

    let incoming =
        serde_json::from_slice(bytes).map_err(|_| Error::invalid("invalid secret delivery"))?;
    launch_environment(incoming, instance, attempt, spec)
}

fn launch_environment(
    mut incoming: Incoming,
    instance: InstanceId,
    attempt: AttemptId,
    spec: &InstanceSpec,
) -> Result<LaunchEnvironment> {
    if incoming.version != versions::CLUSTER_PROTOCOL
        || incoming.instance != instance
        || incoming.attempt != attempt
    {
        return Err(Error::invalid(
            "private secret handoff has the wrong identity",
        ));
    }

    capsid_model::validate_secret_bindings(&spec.secret_environment, &spec.environment)?;
    if incoming.env.len() != spec.environment.len() + spec.secret_environment.len()
        || spec
            .environment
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
