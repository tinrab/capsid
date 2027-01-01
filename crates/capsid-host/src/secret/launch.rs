use std::{collections::BTreeMap, fmt, str};

use capsid_model::AttemptId;
use capsid_protocol::{
    GuestAction, GuestRequest, ProcessSettings, VERSION, secrets::validate_environment_value,
    validate_process_input, workspace::RequiredMount, write_frame,
};
use zeroize::{Zeroize, Zeroizing};

use crate::error::{Error, Result};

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
        validate_environment_value(bytes)?;
        // no-slop-allow: no-discarded-error -- the UTF-8 error gives a byte offset into the secret value
        let value = str::from_utf8(bytes)
            .map_err(|_| Error::invalid("secret environment values must be UTF-8"))?;
        self.values.insert(name.to_owned(), value.to_owned());
        Ok(())
    }

    pub fn expose(&self) -> &BTreeMap<String, String> {
        &self.values
    }

    // What an image says about GPUs never counts. The libraries come last, so
    // that those of the image go first.
    pub fn configure_gpus(&mut self, devices: &str, libraries: Option<&str>) {
        self.values
            .insert("NVIDIA_VISIBLE_DEVICES".to_owned(), devices.to_owned());
        self.values.insert(
            "NVIDIA_DRIVER_CAPABILITIES".to_owned(),
            "compute,utility".to_owned(),
        );
        if let Some(libraries) = libraries {
            let path = self.values.entry("LD_LIBRARY_PATH".to_owned()).or_default();
            if !path.is_empty() {
                path.push(':');
            }

            path.push_str(libraries);
        }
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
                settings: Box::new(settings.clone()),
                identity: Default::default(),
                secrets: Default::default(),
            },
        };
        let mut frame = Zeroizing::new(Vec::new());
        let result = write_frame(&mut *frame, &request);
        if let GuestAction::Launch { env, .. } = &mut request.action {
            for value in env.values_mut() {
                value.zeroize();
            }
        }
        // no-slop-allow: no-discarded-error -- encoding into memory fails only when the frame is too large, which the message says
        result.map_err(|_| {
            Error::invalid("resolved application launch exceeds the guest frame limit")
        })
    }
}

impl fmt::Debug for LaunchEnvironment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LaunchEnvironment([redacted])")
    }
}

impl Drop for LaunchEnvironment {
    fn drop(&mut self) {
        for value in self.values.values_mut() {
            value.zeroize();
        }
    }
}
