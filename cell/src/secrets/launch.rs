//! Ephemeral application environments with immutable secret selections.

use crate::versions;
use std::{collections::BTreeMap, fmt, io};

use zeroize::{Zeroize, Zeroizing};

/// Environment names mapped to immutable encrypted value revisions.
/// Names and references may be retained; decrypted values must not be retained.
pub use crate::domain::SecretBindings as Bindings;

/// Check references and environment ownership before resolving any value.
pub fn validate_bindings(
    bindings: &Bindings,
    ordinary: &BTreeMap<String, String>,
) -> io::Result<()> {
    if bindings.len().saturating_add(ordinary.len()) > 128 {
        return Err(invalid(
            "combined application environment exceeds 128 entries",
        ));
    }
    for (name, reference) in bindings {
        if name.is_empty() || name.len() > 128 || name.contains(['=', '\0']) {
            return Err(invalid("invalid secret environment name"));
        }
        if ordinary.contains_key(name) {
            return Err(invalid("secret and ordinary environment names overlap"));
        }
        if reference.id.is_nil() || reference.revision.get() > i64::MAX as u64 {
            return Err(invalid("invalid secret environment reference"));
        }
    }
    Ok(())
}

/// Temporary resolved environment for a single authorized guest launch.
///
/// Has no serialization or clone implementation. Values are redacted in debug
/// output and erased on drop, including when resolution fails partway through.
pub struct LaunchEnvironment {
    values: BTreeMap<String, String>,
}

impl LaunchEnvironment {
    pub(crate) fn new(ordinary: &BTreeMap<String, String>) -> Self {
        Self {
            values: ordinary.clone(),
        }
    }

    pub(crate) fn insert_secret(&mut self, name: &str, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > 4096 || bytes.contains(&0) {
            return Err(invalid(
                "secret environment value exceeds 4096 bytes or contains NUL",
            ));
        }
        let value = std::str::from_utf8(bytes)
            .map_err(|_| invalid("secret environment values must be UTF-8"))?;
        self.values.insert(name.to_owned(), value.to_owned());
        Ok(())
    }

    /// Borrow plaintext only at the authorized launch transport boundary.
    /// The caller must not persist or log these values or their copies.
    pub fn expose(&self) -> &BTreeMap<String, String> {
        &self.values
    }

    /// Apply host-selected proxy settings before validating or handing off launch
    /// input. Erase replaced values because they may have come from managed secrets.
    pub(crate) fn configure_proxy(
        &mut self,
        endpoint: &str,
        private: Option<&crate::private_network::Attachment>,
    ) {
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
        let mut bypass = std::collections::BTreeSet::from(["172.30.0.1"]);
        for permission in private.into_iter().flat_map(|attachment| &attachment.allow) {
            bypass.insert(permission.service.as_str());
        }
        let bypass = bypass.into_iter().collect::<Vec<_>>().join(",");
        for key in ["NO_PROXY", "no_proxy"] {
            self.values.insert(key.into(), bypass.clone());
        }
        self.configure_broker(endpoint);
    }

    /// Point the guest at the gateway's broker routes without proxying other traffic.
    pub(crate) fn configure_broker(&mut self, endpoint: &str) {
        if let Some(mut old) = self.values.remove("CELL_BROKER_URL") {
            old.zeroize();
        }
        self.values.insert(
            "CELL_BROKER_URL".into(),
            format!("http://{endpoint}/broker"),
        );
    }

    /// Validate the complete application input and actual encoded guest frame.
    /// The fixed-length attempt UUID has the same wire size as a real attempt.
    pub(crate) fn validate_launch(
        &self,
        argv: &[String],
        settings: &cell_protocol::ProcessSettings,
        workspaces: &[cell_protocol::workspace::RequiredMount],
    ) -> io::Result<()> {
        crate::domain::validate_application_input(argv, &self.values)?;
        if argv.is_empty() || argv[0].is_empty() {
            return Err(invalid("invalid application command"));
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
        result.map_err(|_| invalid("resolved application launch exceeds the guest frame limit"))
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

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[derive(serde::Serialize)]
struct Outgoing<'a> {
    version: u32,
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    env: &'a BTreeMap<String, String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming {
    version: u32,
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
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
    writer: &mut std::os::unix::net::UnixStream,
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    environment: &LaunchEnvironment,
) -> io::Result<()> {
    writer.set_write_timeout(Some(std::time::Duration::from_secs(2)))?;
    cell_protocol::write_frame(
        writer,
        &Outgoing {
            version: versions::CLUSTER,
            instance,
            attempt,
            env: environment.expose(),
        },
    )
    .map_err(|_| invalid("private secret handoff could not be sent"))
}

pub(crate) fn receive_launch_environment(
    reader: &mut std::os::unix::net::UnixStream,
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    spec: &crate::domain::InstanceSpec,
) -> io::Result<LaunchEnvironment> {
    use std::io::Read;
    reader.set_read_timeout(Some(std::time::Duration::from_secs(2)))?;
    let incoming: Incoming =
        cell_protocol::read_frame(reader).map_err(|_| invalid("invalid private secret handoff"))?;
    let mut extra = [0];
    if reader
        .read(&mut extra)
        .map_err(|_| invalid("private secret handoff did not finish"))?
        != 0
    {
        return Err(invalid("private secret handoff has trailing bytes"));
    }
    validate_incoming(incoming, instance, attempt, spec)
}

pub(crate) fn encode_launch_environment(
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    environment: &LaunchEnvironment,
) -> io::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(&Outgoing {
        version: versions::CLUSTER,
        instance,
        attempt,
        env: environment.expose(),
    })
    .map_err(|_| invalid("secret delivery encoding failed"))?;
    if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
        return Err(invalid("secret delivery exceeds the frame limit"));
    }
    Ok(bytes)
}

pub(crate) fn decode_launch_environment(
    bytes: &[u8],
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    spec: &crate::domain::InstanceSpec,
) -> io::Result<LaunchEnvironment> {
    if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
        return Err(invalid("secret delivery exceeds the frame limit"));
    }
    let incoming = serde_json::from_slice(bytes).map_err(|_| invalid("invalid secret delivery"))?;
    validate_incoming(incoming, instance, attempt, spec)
}

fn validate_incoming(
    mut incoming: Incoming,
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    spec: &crate::domain::InstanceSpec,
) -> io::Result<LaunchEnvironment> {
    if incoming.version != versions::CLUSTER
        || incoming.instance != instance
        || incoming.attempt != attempt
    {
        return Err(invalid("private secret handoff has the wrong identity"));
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
        return Err(invalid(
            "private secret handoff does not match the retained environment",
        ));
    }
    let environment = LaunchEnvironment {
        values: std::mem::take(&mut incoming.env),
    };
    environment.validate_launch(&spec.argv, &spec.process, &[])?;
    Ok(environment)
}
